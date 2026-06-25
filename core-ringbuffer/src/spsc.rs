// =============================================================================
// SPSC Queue — Lock-Free Single-Producer/Single-Consumer Queue
// =============================================================================
// This module ties together the memory primitives from Cycle 2 (Sequence,
// RingBuffer) into a complete lock-free SPSC queue with FlatBuffers integration.
//
// Memory Ordering Contract:
// ┌────────────────────────────────────────────────────────────────────────┐
// │  Producer Thread              │  Consumer Thread                      │
// │                               │                                       │
// │  1. Write data to slot        │                                       │
// │  2. write_seq.store(Release) ─┼──► 3. write_seq.load(Acquire)         │
// │                               │     4. Read data from slot            │
// │                               │     5. read_seq.store(Release) ──┐    │
// │  6. read_seq.load(Acquire) ◄──┼──────────────────────────────────┘    │
// └────────────────────────────────────────────────────────────────────────┘
//
// The Release/Acquire pairs create happens-before relationships:
//   - Step 2 → Step 3: Consumer sees all data the producer wrote
//   - Step 5 → Step 6: Producer sees the consumer has finished with the slot
//
// No SeqCst is used anywhere — only Acquire/Release as mandated by the
// workspace rules.
// =============================================================================

use std::sync::atomic::Ordering;
use std::sync::Arc;

use crate::buffer::RingBuffer;
use crate::sequence::Sequence;
use crate::wait::{BusySpin, WaitStrategy};


/// Maximum payload size per ring buffer slot (bytes).
///
/// Sized to comfortably fit serialized FlatBuffer Event payloads (typically
/// 60-100 bytes) with headroom for variable-length string fields and future
/// schema evolution. Keeping slots under 4 cache lines (256 bytes) maximizes
/// L1 cache utilization during sequential access.
pub const SLOT_DATA_CAPACITY: usize = 256;

// =============================================================================
// Slot — Fixed-Size Byte Buffer for Serialized Payloads
// =============================================================================

/// A fixed-size byte buffer slot for transporting serialized data through
/// the ring buffer.
///
/// Each `Slot` pre-allocates space for one serialized FlatBuffer payload.
/// The producer writes raw bytes into `data` and records the valid length
/// in `len`. The consumer reads exactly `len` bytes, passing them to
/// FlatBuffers' zero-copy deserializer.
///
/// # Layout
/// ```text
/// ┌─────────┬──────────────────────────────────────────┐
/// │ len (8) │ data (256 bytes)                         │
/// └─────────┴──────────────────────────────────────────┘
/// Total: 264 bytes
/// ```
#[repr(C)]
pub struct Slot {
    /// Number of valid bytes in `data`. Set by the producer after serialization.
    len: usize,
    /// Raw byte storage for serialized FlatBuffer data.
    data: [u8; SLOT_DATA_CAPACITY],
}

impl Slot {
    /// Creates a new zero-initialized slot.
    #[inline]
    pub const fn new() -> Self {
        Self {
            len: 0,
            data: [0u8; SLOT_DATA_CAPACITY],
        }
    }

    /// Writes `src` bytes into the slot.
    ///
    /// # Panics
    /// If `src.len()` exceeds [`SLOT_DATA_CAPACITY`].
    #[inline]
    pub fn write_bytes(&mut self, src: &[u8]) {
        assert!(
            src.len() <= SLOT_DATA_CAPACITY,
            "Payload size {} exceeds slot capacity {}",
            src.len(),
            SLOT_DATA_CAPACITY
        );
        self.data[..src.len()].copy_from_slice(src);
        self.len = src.len();
    }

    /// Returns the valid data bytes in this slot.
    ///
    /// This slice points directly into the ring buffer's pre-allocated memory.
    /// When used with FlatBuffers' `root::<Event>()`, this enables true
    /// zero-copy deserialization — no parsing, no allocation.
    #[inline]
    pub fn data(&self) -> &[u8] {
        &self.data[..self.len]
    }

    /// Returns the number of valid bytes.
    #[inline]
    pub fn len(&self) -> usize {
        self.len
    }

    /// Returns `true` if the slot contains no valid data.
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }
}

impl Default for Slot {
    fn default() -> Self {
        Self::new()
    }
}

// =============================================================================
// Inner — Shared State Between Producer and Consumer
// =============================================================================

/// Shared state allocated once and wrapped in `Arc` for the producer and
/// consumer handles.
///
/// # Memory Layout (False Sharing Prevention)
/// ```text
/// ┌─────────────────────────────┐
/// │ buffer: RingBuffer<Slot>    │  ← shared, read-only after init
/// ├─────────────────────────────┤
/// │ write_seq: Sequence         │  ← 64-byte aligned (own cache line)
/// │ [56 bytes padding]          │     Written by producer, read by consumer
/// ├─────────────────────────────┤
/// │ read_seq: Sequence          │  ← 64-byte aligned (own cache line)
/// │ [56 bytes padding]          │     Written by consumer, read by producer
/// └─────────────────────────────┘
/// ```
///
/// `write_seq` and `read_seq` are each `#[repr(C, align(64))]` `Sequence`
/// values, guaranteeing they occupy separate cache lines. This prevents the
/// MESI protocol from bouncing cache lines between cores when the producer
/// and consumer update their respective counters.
struct Inner {
    /// Pre-allocated ring buffer holding `Slot` entries.
    buffer: RingBuffer<Slot>,

    /// Number of items committed by the producer. The producer stores with
    /// `Release` after writing slot data; the consumer loads with `Acquire`
    /// to check for new data.
    write_seq: Sequence,

    /// Number of items consumed by the consumer. The consumer stores with
    /// `Release` after finishing with a slot; the producer loads with
    /// `Acquire` to check for free slots (back-pressure).
    read_seq: Sequence,
}

// =============================================================================
// Error Type
// =============================================================================

/// Error returned when the ring buffer is full and cannot accept a new publish.
///
/// This is a non-blocking signal — the producer should either retry, yield,
/// or apply a wait strategy (Cycle 4 will add configurable strategies).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Full;

impl std::fmt::Display for Full {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "ring buffer is full")
    }
}

impl std::error::Error for Full {}

// =============================================================================
// Producer — Write-Side Handle
// =============================================================================

/// The write-side handle of the SPSC queue.
///
/// Owns the exclusive right to write into ring buffer slots and advance the
/// write sequence counter. Exactly one `Producer` exists per queue.
///
/// # Thread Safety
/// `Producer` is `Send` (can be moved to the producer thread) but should be
/// used by exactly one thread. The `&mut self` requirement on [`try_publish`]
/// prevents concurrent writes at the API level.
///
/// # Hot-Path Optimization
/// The producer caches the consumer's read position locally in
/// `cached_read_seq`. This avoids an atomic `Acquire` load on every publish —
/// the atomic is only read when the producer suspects the buffer might be full
/// (i.e., when `next_write - cached_read_seq >= capacity`).
///
/// [`try_publish`]: Producer::try_publish
pub struct Producer {
    inner: Arc<Inner>,
    /// Next sequence number to write. Local to the producer thread (non-atomic).
    /// Only the producer reads/writes this field.
    next_write: u64,
    /// Cached consumer read position. Lazily refreshed via `Acquire` load
    /// only when the producer detects a potential full-buffer condition.
    cached_read_seq: u64,
}

impl Producer {
    /// Attempts to publish a byte payload into the next available slot.
    ///
    /// The payload bytes (typically from `FlatBufferBuilder::finished_data()`)
    /// are copied into the ring buffer's pre-allocated slot. After the copy,
    /// the write sequence is advanced with `Release` ordering, making the
    /// data visible to the consumer.
    ///
    /// # Returns
    /// - `Ok(())` — Payload written and published.
    /// - `Err(Full)` — Ring buffer is full; consumer hasn't freed slots.
    ///
    /// # Memory Ordering
    /// 1. Slot data is written BEFORE `write_seq` is advanced.
    /// 2. `write_seq.store(Release)` ensures all prior writes are visible
    ///    to the consumer's `Acquire` load.
    ///
    /// # Panics
    /// If `data.len()` exceeds [`SLOT_DATA_CAPACITY`].
    pub fn try_publish(&mut self, data: &[u8]) -> Result<(), Full> {
        let capacity = self.inner.buffer.capacity() as u64;

        // Fast path: check the locally cached consumer position.
        // This avoids an atomic Acquire load on every publish.
        if self.next_write - self.cached_read_seq >= capacity {
            // Buffer appears full — refresh the cache with an actual atomic read.
            // This is the ONLY Acquire load on the producer hot path when the
            // buffer is not full.
            self.cached_read_seq = self.inner.read_seq.load(Ordering::Acquire);
            if self.next_write - self.cached_read_seq >= capacity {
                return Err(Full);
            }
        }

        // Write data into the pre-allocated slot.
        let index = self.inner.buffer.index(self.next_write);
        unsafe {
            // Safety: We have exclusive write access to this slot because:
            // 1. We are the only producer (SPSC guarantee).
            // 2. The capacity check above ensures the consumer has finished
            //    reading this slot (it's at least `capacity` positions behind).
            let slot_ptr = self.inner.buffer.slot_mut(index);
            let slot = (&mut *slot_ptr).assume_init_mut();
            slot.write_bytes(data);
        }

        // Publish: advance write_seq with Release ordering.
        // This creates a happens-before edge: all slot writes above are
        // guaranteed visible to the consumer when it loads write_seq with Acquire.
        self.next_write += 1;
        self.inner.write_seq.store(self.next_write, Ordering::Release);

        Ok(())
    }

    /// Returns the number of items currently pending in the queue (approximate).
    ///
    /// Useful for monitoring buffer utilization. The value is approximate
    /// because the consumer may advance its position between the reads.
    #[inline]
    pub fn pending_count(&self) -> u64 {
        let read = self.inner.read_seq.load(Ordering::Relaxed);
        self.next_write.saturating_sub(read)
    }

    /// Returns the total capacity of the underlying ring buffer.
    #[inline]
    pub fn capacity(&self) -> usize {
        self.inner.buffer.capacity()
    }
}

// =============================================================================
// Consumer — Read-Side Handle
// =============================================================================

/// The read-side handle of the SPSC queue.
///
/// Owns the exclusive right to read from ring buffer slots and advance the
/// read sequence counter. Exactly one `Consumer` exists per queue.
///
/// # Zero-Copy FlatBuffers Access
/// The [`try_consume`] method provides a callback with a byte slice pointing
/// directly into the ring buffer's pre-allocated memory. Passing this slice
/// to `flatbuffers::root::<Event>()` achieves true zero-copy deserialization:
/// the FlatBuffers accessor struct reads field values via pointer arithmetic
/// over the original bytes — no parsing, no allocation, no memcpy.
///
/// [`try_consume`]: Consumer::try_consume
pub struct Consumer<W: WaitStrategy> {
    inner: Arc<Inner>,
    /// Next sequence number to read. Local to the consumer thread (non-atomic).
    /// Only the consumer reads/writes this field.
    next_read: u64,
    wait_strategy: W,
}

unsafe impl<W: WaitStrategy> Send for Consumer<W> {}

impl<W: WaitStrategy> Consumer<W> {
    /// Attempts to consume the next available payload.
    ///
    /// If data is available, calls `f` with the raw bytes from the slot and
    /// returns `Some(R)`. If the buffer is empty, returns `None` without
    /// blocking.
    ///
    /// The byte slice passed to `f` points directly into the ring buffer's
    /// pre-allocated memory. After `f` returns, the read position is advanced
    /// and the slot becomes available for the producer to reuse.
    ///
    /// # Memory Ordering
    /// 1. `write_seq.load(Acquire)` ensures we see all data the producer
    ///    wrote before publishing.
    /// 2. After `f` completes, `read_seq.store(Release)` signals the producer
    ///    that this slot is free for reuse.
    ///
    /// # Zero-Copy FlatBuffers Example
    /// ```ignore
    /// consumer.try_consume(|bytes| {
    ///     let event = flatbuffers::root::<Event>(bytes).unwrap();
    ///     println!("price: {}", event.price());
    ///     // `bytes` points directly into the ring buffer — zero copy!
    /// });
    /// ```
    pub fn try_consume<R>(&mut self, f: impl FnOnce(&[u8]) -> R) -> Option<R> {
        // Check if the producer has published new data.
        // Acquire ordering ensures we see all slot writes that happened before
        // the producer's Release store on write_seq.
        let available = self.inner.write_seq.load(Ordering::Acquire);
        if self.next_read >= available {
            return None; // Buffer is empty
        }

        // Read data from the slot.
        let index = self.inner.buffer.index(self.next_read);
        let result = unsafe {
            // Safety: The producer has finished writing this slot (verified by
            // the Acquire load above). We are the only consumer (SPSC guarantee).
            let slot_ptr = self.inner.buffer.slot(index);
            let slot = (&*slot_ptr).assume_init_ref();
            f(slot.data())
        };

        // Advance read position with Release ordering.
        // This creates a happens-before edge: the producer's Acquire load on
        // read_seq will see that we've finished with this slot.
        self.next_read += 1;
        self.inner.read_seq.store(self.next_read, Ordering::Release);

        Some(result)
    }

    /// Consumes the next available payload, blocking if it is not yet available.
    pub fn consume_blocking<R>(&mut self, f: impl FnOnce(&[u8]) -> R) -> R {
        let index = self.inner.buffer.index(self.next_read);
        
        let result = unsafe {
            let slot_ptr = self.inner.buffer.slot(index);
            let slot = (&*slot_ptr).assume_init_ref();
            
            self.wait_strategy.wait_for(|| {
                self.inner.write_seq.load(Ordering::Acquire) > self.next_read
            });
            
            f(slot.data())
        };

        self.next_read += 1;
        self.inner.read_seq.store(self.next_read, Ordering::Release);

        result
    }

    /// Returns the number of items available to consume (approximate).
    #[inline]
    pub fn available_count(&self) -> u64 {
        let written = self.inner.write_seq.load(Ordering::Relaxed);
        written.saturating_sub(self.next_read)
    }

    /// Returns the total capacity of the underlying ring buffer.
    #[inline]
    pub fn capacity(&self) -> usize {
        self.inner.buffer.capacity()
    }
}

// =============================================================================
// Factory Function
// =============================================================================

/// Creates a new SPSC (Single-Producer, Single-Consumer) queue.
///
/// Returns a `(Producer, Consumer)` pair. Each handle must be used on exactly
/// one thread. The ring buffer is pre-allocated with `capacity` slots at
/// creation time — no further heap allocation occurs during operation.
///
/// # Panics
/// If `capacity` is not a power of two or is zero.
///
/// # Example
/// ```
/// use core_ringbuffer::spsc;
///
/// let (mut producer, mut consumer) = spsc::spsc(1024);
///
/// producer.try_publish(b"hello world").unwrap();
///
/// consumer.try_consume(|data| {
///     assert_eq!(data, b"hello world");
/// }).expect("should have data");
/// ```
pub fn spsc(capacity: usize) -> (Producer, Consumer<BusySpin>) {
    spsc_with_wait(capacity, BusySpin)
}

/// Creates a new SPSC queue using a custom wait strategy.
pub fn spsc_with_wait<W: WaitStrategy>(capacity: usize, wait_strategy: W) -> (Producer, Consumer<W>) {
    let buffer = RingBuffer::<Slot>::new(capacity);

    // Pre-initialize all slots to avoid MaybeUninit UB when creating
    // references in the producer/consumer hot paths. This O(n) cost is
    // paid once at queue creation — not on the hot path.
    for i in 0..capacity {
        unsafe {
            let ptr = buffer.slot_mut(i);
            (&mut *ptr).write(Slot::new());
        }
    }

    let inner = Arc::new(Inner {
        buffer,
        write_seq: Sequence::new(0),
        read_seq: Sequence::new(0),
    });

    let producer = Producer {
        inner: Arc::clone(&inner),
        next_write: 0,
        cached_read_seq: 0,
    };

    let consumer = Consumer {
        inner: Arc::clone(&inner),
        next_read: 0,
        wait_strategy,
    };

    (producer, consumer)
}

// =============================================================================
// Unit Tests — SPSC Lock-Free Synchronization & FlatBuffers Integration
// =============================================================================
#[cfg(test)]
mod tests {
    use super::*;
    use crate::event_generated::event::{Event, EventArgs};
    use flatbuffers::FlatBufferBuilder;

    // ── Basic Publish / Consume ───────────────────────────────────────────

    #[test]
    fn test_single_publish_consume() {
        let (mut producer, mut consumer) = spsc(4);

        producer.try_publish(b"hello").unwrap();

        let result = consumer.try_consume(|data| {
            assert_eq!(data, b"hello");
            42
        });
        assert_eq!(result, Some(42));
    }

    #[test]
    fn test_consume_empty_returns_none() {
        let (_producer, mut consumer) = spsc(4);
        assert!(consumer.try_consume(|_| ()).is_none());
    }

    #[test]
    fn test_publish_full_returns_error() {
        let (mut producer, _consumer) = spsc(4);

        for i in 0..4u8 {
            producer.try_publish(&[i]).unwrap();
        }

        assert_eq!(producer.try_publish(&[99]), Err(Full));
    }

    #[test]
    fn test_sequential_publish_consume() {
        let (mut producer, mut consumer) = spsc(8);

        for i in 0..8u64 {
            producer.try_publish(&i.to_le_bytes()).unwrap();
        }

        for i in 0..8u64 {
            consumer
                .try_consume(|data| {
                    let val = u64::from_le_bytes(data.try_into().unwrap());
                    assert_eq!(val, i, "Mismatch at position {i}");
                })
                .expect("should have data");
        }

        assert!(consumer.try_consume(|_| ()).is_none());
    }

    // ── Wrap-Around Behavior ──────────────────────────────────────────────

    #[test]
    fn test_wrap_around_multiple_laps() {
        let (mut producer, mut consumer) = spsc(4);

        // Run 10 laps through a 4-slot buffer (40 total messages)
        for lap in 0..10u64 {
            for slot in 0..4u64 {
                let val = lap * 4 + slot;
                producer.try_publish(&val.to_le_bytes()).unwrap();
            }

            for slot in 0..4u64 {
                let expected = lap * 4 + slot;
                consumer
                    .try_consume(|data| {
                        let val = u64::from_le_bytes(data.try_into().unwrap());
                        assert_eq!(val, expected);
                    })
                    .expect("should have data");
            }
        }
    }

    // ── Back-Pressure (Cached Read Sequence) ─────────────────────────────

    #[test]
    fn test_producer_unblocks_after_consume() {
        let (mut producer, mut consumer) = spsc(2);

        // Fill buffer
        producer.try_publish(b"a").unwrap();
        producer.try_publish(b"b").unwrap();
        assert_eq!(producer.try_publish(b"c"), Err(Full));

        // Consume one slot — frees it for the producer
        consumer.try_consume(|data| assert_eq!(data, b"a")).unwrap();

        // Producer should now succeed (refreshes cached read seq)
        producer.try_publish(b"c").unwrap();

        // Verify FIFO ordering is preserved
        consumer.try_consume(|data| assert_eq!(data, b"b")).unwrap();
        consumer.try_consume(|data| assert_eq!(data, b"c")).unwrap();
    }

    #[test]
    fn test_alternating_publish_consume() {
        let (mut producer, mut consumer) = spsc(2);

        // Alternate single publish/consume for many iterations.
        // This tests the back-pressure mechanism extensively because the
        // buffer is always near-full.
        for i in 0..1000u64 {
            producer.try_publish(&i.to_le_bytes()).unwrap();
            consumer
                .try_consume(|data| {
                    let val = u64::from_le_bytes(data.try_into().unwrap());
                    assert_eq!(val, i);
                })
                .expect("should have data");
        }
    }

    // ── Capacity Edge Cases ──────────────────────────────────────────────

    #[test]
    fn test_capacity_one() {
        let (mut producer, mut consumer) = spsc(1);

        for i in 0..100u64 {
            producer.try_publish(&i.to_le_bytes()).unwrap();
            consumer
                .try_consume(|data| {
                    let val = u64::from_le_bytes(data.try_into().unwrap());
                    assert_eq!(val, i);
                })
                .expect("should have data");
        }
    }

    #[test]
    fn test_large_capacity() {
        let (mut producer, mut consumer) = spsc(65536); // 2^16

        // Fill entirely
        for i in 0..65536u64 {
            producer.try_publish(&i.to_le_bytes()).unwrap();
        }
        assert_eq!(producer.try_publish(b"overflow"), Err(Full));

        // Drain entirely
        for i in 0..65536u64 {
            consumer
                .try_consume(|data| {
                    let val = u64::from_le_bytes(data.try_into().unwrap());
                    assert_eq!(val, i);
                })
                .expect("should have data");
        }
        assert!(consumer.try_consume(|_| ()).is_none());
    }

    // ── Monitoring ───────────────────────────────────────────────────────

    #[test]
    fn test_pending_and_available_counts() {
        let (mut producer, mut consumer) = spsc(8);

        assert_eq!(producer.pending_count(), 0);
        assert_eq!(consumer.available_count(), 0);

        producer.try_publish(b"one").unwrap();
        producer.try_publish(b"two").unwrap();
        producer.try_publish(b"three").unwrap();

        assert_eq!(producer.pending_count(), 3);
        assert_eq!(consumer.available_count(), 3);

        consumer.try_consume(|_| ()).unwrap();

        assert_eq!(consumer.available_count(), 2);
    }

    #[test]
    fn test_capacity_accessor() {
        let (producer, consumer) = spsc(256);
        assert_eq!(producer.capacity(), 256);
        assert_eq!(consumer.capacity(), 256);
    }

    // ── FlatBuffers Integration ──────────────────────────────────────────

    /// Core integration test: FlatBuffers event through the SPSC queue.
    ///
    /// Proves the complete data path:
    /// 1. Producer serializes a FlatBuffer Event
    /// 2. Serialized bytes are published into a ring buffer slot
    /// 3. Consumer reads the bytes with Acquire ordering
    /// 4. FlatBuffers' `root::<Event>()` deserializes zero-copy from the slot
    /// 5. All field values are correct
    #[test]
    fn test_flatbuffers_event_through_spsc() {
        let (mut producer, mut consumer) = spsc(8);

        // --- Producer: serialize and publish ---
        let mut builder = FlatBufferBuilder::with_capacity(128);
        let symbol = builder.create_string("AAPL");
        let event = Event::create(
            &mut builder,
            &EventArgs {
                timestamp_ns: 1_719_273_600_000_000_000,
                symbol: Some(symbol),
                price: 195.89,
                volume: 1_500_000,
                sequence_id: 0,
            },
        );
        builder.finish(event, None);
        producer.try_publish(builder.finished_data()).unwrap();

        // --- Consumer: zero-copy deserialize from ring buffer slot ---
        consumer
            .try_consume(|slot_data| {
                let event = flatbuffers::root::<Event>(slot_data)
                    .expect("Failed to deserialize Event from ring buffer slot");

                assert_eq!(event.timestamp_ns(), 1_719_273_600_000_000_000);
                assert_eq!(event.symbol(), Some("AAPL"));
                assert!((event.price() - 195.89).abs() < f64::EPSILON);
                assert_eq!(event.volume(), 1_500_000);
                assert_eq!(event.sequence_id(), 0);
            })
            .expect("should have data");
    }

    /// Integration test: Multiple distinct FlatBuffers events in sequence.
    ///
    /// Verifies ordering and data integrity across 5 events with different
    /// payloads, reusing the FlatBufferBuilder (zero-alloc per event).
    #[test]
    fn test_multiple_flatbuffer_events_through_spsc() {
        let (mut producer, mut consumer) = spsc(16);
        let symbols = ["AAPL", "GOOGL", "MSFT", "TSLA", "AMZN"];
        let mut builder = FlatBufferBuilder::with_capacity(128);

        // Publish 5 events
        for (i, sym) in symbols.iter().enumerate() {
            builder.reset();
            let symbol = builder.create_string(sym);
            let event = Event::create(
                &mut builder,
                &EventArgs {
                    timestamp_ns: 1_000_000_000 * (i as i64),
                    symbol: Some(symbol),
                    price: 100.0 + (i as f64 * 25.0),
                    volume: 1000 * (i as u64 + 1),
                    sequence_id: i as u64,
                },
            );
            builder.finish(event, None);
            producer.try_publish(builder.finished_data()).unwrap();
        }

        // Consume and verify all 5 events in FIFO order
        for (i, sym) in symbols.iter().enumerate() {
            consumer
                .try_consume(|slot_data| {
                    let event =
                        flatbuffers::root::<Event>(slot_data).expect("deserialization failed");

                    assert_eq!(event.sequence_id(), i as u64, "wrong sequence_id at {i}");
                    assert_eq!(event.symbol(), Some(*sym), "wrong symbol at {i}");
                    assert_eq!(event.volume(), 1000 * (i as u64 + 1));
                    assert!(
                        (event.price() - (100.0 + i as f64 * 25.0)).abs() < f64::EPSILON,
                        "wrong price at {i}"
                    );
                })
                .unwrap_or_else(|| panic!("expected event at position {i}"));
        }
    }

    /// Integration test: FlatBuffers events surviving ring buffer wrap-around.
    ///
    /// Uses a small capacity (4) and pushes 20 events to force 5 complete
    /// laps through the buffer. Verifies data integrity persists across
    /// slot reuse boundaries.
    #[test]
    fn test_flatbuffer_events_across_wrap_boundary() {
        let (mut producer, mut consumer) = spsc(4);
        let mut builder = FlatBufferBuilder::with_capacity(128);

        for i in 0..20u64 {
            builder.reset();
            let sym = format!("SYM-{i}");
            let symbol = builder.create_string(&sym);
            let event = Event::create(
                &mut builder,
                &EventArgs {
                    timestamp_ns: i as i64,
                    symbol: Some(symbol),
                    price: i as f64 * 1.5,
                    volume: i,
                    sequence_id: i,
                },
            );
            builder.finish(event, None);
            producer.try_publish(builder.finished_data()).unwrap();

            consumer
                .try_consume(|slot_data| {
                    let event = flatbuffers::root::<Event>(slot_data)
                        .expect("deserialization failed across wrap");

                    assert_eq!(event.sequence_id(), i);
                    assert!((event.price() - i as f64 * 1.5).abs() < f64::EPSILON);
                    assert_eq!(event.volume(), i);
                })
                .expect("should have data after publish");
        }
    }

    /// Integration test: Batch fill then batch drain with FlatBuffers.
    ///
    /// Fills the entire buffer with FlatBuffer events, then drains all of
    /// them. Tests the producer's back-pressure mechanism at capacity.
    #[test]
    fn test_flatbuffer_batch_fill_drain() {
        let (mut producer, mut consumer) = spsc(8);
        let mut builder = FlatBufferBuilder::with_capacity(128);

        // Batch fill
        for i in 0..8u64 {
            builder.reset();
            let symbol = builder.create_string("BATCH");
            let event = Event::create(
                &mut builder,
                &EventArgs {
                    timestamp_ns: i as i64 * 1_000_000,
                    symbol: Some(symbol),
                    price: i as f64,
                    volume: i * 100,
                    sequence_id: i,
                },
            );
            builder.finish(event, None);
            producer.try_publish(builder.finished_data()).unwrap();
        }

        // Buffer should be full
        builder.reset();
        let symbol = builder.create_string("OVERFLOW");
        let event = Event::create(
            &mut builder,
            &EventArgs {
                timestamp_ns: 999,
                symbol: Some(symbol),
                price: 0.0,
                volume: 0,
                sequence_id: 999,
            },
        );
        builder.finish(event, None);
        assert_eq!(producer.try_publish(builder.finished_data()), Err(Full));

        // Batch drain
        for i in 0..8u64 {
            consumer
                .try_consume(|slot_data| {
                    let event = flatbuffers::root::<Event>(slot_data).unwrap();
                    assert_eq!(event.sequence_id(), i);
                    assert_eq!(event.symbol(), Some("BATCH"));
                })
                .expect("should have data");
        }

        assert!(consumer.try_consume(|_| ()).is_none());
    }

    // ── Slot Unit Tests ──────────────────────────────────────────────────

    #[test]
    fn test_slot_write_and_read() {
        let mut slot = Slot::new();
        slot.write_bytes(b"test data");
        assert_eq!(slot.data(), b"test data");
        assert_eq!(slot.len(), 9);
        assert!(!slot.is_empty());
    }

    #[test]
    fn test_slot_empty() {
        let slot = Slot::new();
        assert!(slot.is_empty());
        assert_eq!(slot.len(), 0);
        assert_eq!(slot.data(), b"");
    }

    #[test]
    #[should_panic(expected = "exceeds slot capacity")]
    fn test_slot_overflow_panics() {
        let mut slot = Slot::new();
        let oversized = [0u8; SLOT_DATA_CAPACITY + 1];
        slot.write_bytes(&oversized);
    }

    #[test]
    fn test_slot_max_capacity_write() {
        let mut slot = Slot::new();
        let max_data = [42u8; SLOT_DATA_CAPACITY];
        slot.write_bytes(&max_data);
        assert_eq!(slot.len(), SLOT_DATA_CAPACITY);
        assert_eq!(slot.data(), &max_data[..]);
    }

    #[test]
    fn test_slot_overwrite() {
        let mut slot = Slot::new();
        slot.write_bytes(b"first");
        assert_eq!(slot.data(), b"first");

        slot.write_bytes(b"second payload");
        assert_eq!(slot.data(), b"second payload");
        assert_eq!(slot.len(), 14);
    }
}
