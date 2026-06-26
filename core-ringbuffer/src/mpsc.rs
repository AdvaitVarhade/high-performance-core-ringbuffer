use crate::sequence::Sequence;
use crate::buffer::RingBuffer;
use crate::spsc::Full;
use crate::wait::{BusySpin, WaitStrategy};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

// =============================================================================
// MpscSlot — Two-Stage Commit Slot
// =============================================================================

/// A slot with an embedded atomic publication sequence header.
/// This prevents the single consumer from reading a slot that a lagging 
/// producer has claimed but not yet finished writing.
#[repr(C, align(64))]
pub struct MpscSlot {
    /// Tracks the exact sequence number that this slot is populated with.
    /// Uses `AtomicU64::MAX` to indicate an empty or uninitialized slot.
    pub published_seq: AtomicU64,
    pub len: usize,
    pub data: [u8; 256],
}

impl MpscSlot {
    #[inline]
    pub const fn new() -> Self {
        Self {
            published_seq: AtomicU64::new(u64::MAX),
            len: 0,
            data: [0u8; 256],
        }
    }

    /// Exposes the immutable underlying data slice of valid bytes.
    #[inline]
    pub fn data(&self) -> &[u8] {
        &self.data[..self.len]
    }

    /// Writes raw bytes into the slot. Must only be called by the producer
    /// who has exclusively claimed this slot via `claim_seq`.
    #[inline]
    pub fn write_bytes(&mut self, src: &[u8]) {
        self.len = src.len();
        self.data[..self.len].copy_from_slice(src);
    }
}

// =============================================================================
// Two-Stage Commit Guard
// =============================================================================

/// A pinning guard for a claimed slot. Ensures that if an asynchronous task
/// drops or panics while holding the slot, the slot is safely poisoned instead
/// of deadlocking the consumer.
pub struct ClaimedMpscSlot<'a> {
    slot: &'a mut MpscSlot,
    sequence: u64,
    committed: bool,
}

impl<'a> ClaimedMpscSlot<'a> {
    #[inline]
    pub fn data_mut(&mut self) -> &mut [u8] {
        &mut self.slot.data
    }

    #[inline]
    pub fn commit(mut self, len: usize) {
        self.slot.len = len;
        self.slot.published_seq.store(self.sequence, Ordering::Release);
        self.committed = true;
    }
}

impl<'a> Drop for ClaimedMpscSlot<'a> {
    fn drop(&mut self) {
        if !self.committed {
            // Task dropped or panicked! Mark the slot as poisoned so the consumer skips it.
            self.slot.len = usize::MAX;
            self.slot.published_seq.store(self.sequence, Ordering::Release);
        }
    }
}

// =============================================================================
// Producer
// =============================================================================

#[derive(Clone)]
pub struct Producer {
    buffer: Arc<RingBuffer<MpscSlot>>,
    claim_seq: Arc<Sequence>,
    read_seq: Arc<Sequence>,
    cached_read_seq: u64,
}

unsafe impl Send for Producer {}

impl Producer {
    /// Attempts to exclusively claim a slot for zero-copy mutation.
    pub fn claim_slot(&mut self) -> Result<ClaimedMpscSlot<'_>, Full> {
        let capacity = self.buffer.capacity() as u64;

        let sequence = loop {
            let current_claim = self.claim_seq.load(Ordering::Relaxed);
            
            // Back-pressure check
            if current_claim - self.cached_read_seq >= capacity {
                self.cached_read_seq = self.read_seq.load(Ordering::Acquire);
                if current_claim - self.cached_read_seq >= capacity {
                    return Err(Full);
                }
            }

            // Attempt to claim the sequence.
            match self.claim_seq.compare_exchange_weak(
                current_claim,
                current_claim + 1,
                Ordering::Relaxed,
                Ordering::Relaxed,
            ) {
                Ok(seq) => break seq,
                Err(_) => std::hint::spin_loop(),
            }
        };

        // We have exclusively claimed `sequence`.
        let index = self.buffer.index(sequence);
        let slot = unsafe {
            let slot_ptr = self.buffer.slot_mut(index);
            (&mut *slot_ptr).assume_init_mut()
        };

        Ok(ClaimedMpscSlot {
            slot,
            sequence,
            committed: false,
        })
    }

    /// Attempts to publish a payload into the ring buffer.
    pub fn try_publish(&mut self, data: &[u8]) -> Result<(), Full> {
        let mut slot = self.claim_slot()?;
        slot.data_mut()[..data.len()].copy_from_slice(data);
        slot.commit(data.len());
        Ok(())
    }
}

// =============================================================================
// Consumer
// =============================================================================

pub struct Consumer<W: WaitStrategy> {
    buffer: Arc<RingBuffer<MpscSlot>>,
    read_seq: Arc<Sequence>,
    next_read: u64,
    wait_strategy: W,
}

unsafe impl<W: WaitStrategy> Send for Consumer<W> {}

impl<W: WaitStrategy> Consumer<W> {
    /// Attempts to peek at the next available payload without blocking.
    /// Returns the data slice if available. The caller MUST call `advance_cursor()` 
    /// after processing the data to free the slot.
    pub fn try_peek(&mut self) -> Option<&[u8]> {
        let index = self.buffer.index(self.next_read);
        
        let result = unsafe {
            let slot_ptr = self.buffer.slot(index);
            let slot = (&*slot_ptr).assume_init_ref();
            
            // Check if the slot we want has been fully published by a producer.
            let published = slot.published_seq.load(Ordering::Acquire);
            if published != self.next_read {
                return None;
            }
            
            if slot.len == usize::MAX {
                // Poisoned slot from a canceled task. Skip it immediately.
                self.next_read += 1;
                self.read_seq.store(self.next_read, Ordering::Release);
                return self.try_peek(); // Tail recurse to the next slot
            }
            
            slot.data()
        };

        Some(result)
    }

    /// Advances the read cursor. Must be called exactly once after a successful `try_peek`.
    pub fn advance_cursor(&mut self) {
        self.next_read += 1;
        self.read_seq.store(self.next_read, Ordering::Release);
    }

    /// Attempts to consume the next available payload without blocking using a closure.
    pub fn try_consume<R>(&mut self, mut f: impl FnMut(&[u8]) -> R) -> Option<R> {
        let data = self.try_peek()?;
        let result = f(data);
        self.advance_cursor();
        Some(result)
    }

    /// Consumes the next available payload, blocking if it is not yet available.
    pub fn consume_blocking<R>(&mut self, mut f: impl FnMut(&[u8]) -> R) -> R {
        loop {
            let index = self.buffer.index(self.next_read);
            
            let result = unsafe {
                let slot_ptr = self.buffer.slot(index);
                let slot = (&*slot_ptr).assume_init_ref();
                
                // Wait for the specific slot to be published using the configured wait strategy.
                self.wait_strategy.wait_for(|| {
                    slot.published_seq.load(Ordering::Acquire) == self.next_read
                });
                
                if slot.len == usize::MAX {
                    // Poisoned slot from a canceled task. Skip it.
                    self.next_read += 1;
                    self.read_seq.store(self.next_read, Ordering::Release);
                    continue;
                }
                
                f(slot.data())
            };

            self.next_read += 1;
            self.read_seq.store(self.next_read, Ordering::Release);
            return result;
        }
    }

    #[inline]
    pub fn capacity(&self) -> usize {
        self.buffer.capacity()
    }
}

// =============================================================================
// Factory
// =============================================================================

/// Creates a new MPSC (Multi-Producer, Single-Consumer) queue using the default BusySpin wait strategy.
pub fn mpsc(capacity: usize, num_producers: usize) -> (Vec<Producer>, Consumer<BusySpin>) {
    mpsc_with_wait(capacity, num_producers, BusySpin)
}

/// Creates a new MPSC queue using the UCB1 AdaptiveTuner wait strategy.
pub fn mpsc_adaptive(capacity: usize, num_producers: usize) -> (Vec<Producer>, Consumer<crate::wait::AdaptiveTuner>) {
    let buffer = Arc::new(RingBuffer::<MpscSlot>::new(capacity));
    let claim_seq = Arc::new(Sequence::new(0));
    let read_seq = Arc::new(Sequence::new(0));

    let telemetry = crate::wait::QueueTelemetry {
        write_seq: Arc::clone(&claim_seq), // For MPSC, claim_seq is the write boundary
        read_seq: Arc::clone(&read_seq),
    };
    let wait_strategy = crate::wait::AdaptiveTuner::new(telemetry);

    for i in 0..capacity {
        let index = buffer.index(i as u64);
        unsafe {
            let slot_ptr = buffer.slot_mut(index);
            slot_ptr.write(std::mem::MaybeUninit::new(MpscSlot::new()));
        }
    }

    let mut producers = Vec::with_capacity(num_producers);
    for _ in 0..num_producers {
        producers.push(Producer {
            buffer: Arc::clone(&buffer),
            claim_seq: Arc::clone(&claim_seq),
            read_seq: Arc::clone(&read_seq),
            cached_read_seq: 0,
        });
    }

    let consumer = Consumer {
        buffer,
        read_seq,
        next_read: 0,
        wait_strategy,
    };

    (producers, consumer)
}

/// Creates a new MPSC queue using a custom wait strategy.
pub fn mpsc_with_wait<W: WaitStrategy>(capacity: usize, num_producers: usize, wait_strategy: W) -> (Vec<Producer>, Consumer<W>) {
    let buffer = Arc::new(RingBuffer::<MpscSlot>::new(capacity));

    for i in 0..capacity {
        let index = buffer.index(i as u64);
        unsafe {
            let slot_ptr = buffer.slot_mut(index);
            slot_ptr.write(std::mem::MaybeUninit::new(MpscSlot::new()));
        }
    }

    let claim_seq = Arc::new(Sequence::new(0));
    let read_seq = Arc::new(Sequence::new(0));

    let mut producers = Vec::with_capacity(num_producers);
    for _ in 0..num_producers {
        producers.push(Producer {
            buffer: Arc::clone(&buffer),
            claim_seq: Arc::clone(&claim_seq),
            read_seq: Arc::clone(&read_seq),
            cached_read_seq: 0,
        });
    }

    let consumer = Consumer {
        buffer,
        read_seq,
        next_read: 0,
        wait_strategy,
    };

    (producers, consumer)
}

// =============================================================================
// Unit Tests
// =============================================================================
#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_mpsc_basic_publish_consume() {
        let (mut producers, mut consumer) = mpsc(4, 2);

        producers[0].try_publish(b"test1").unwrap();
        producers[1].try_publish(b"test2").unwrap();

        let res = consumer.try_consume(|data| {
            assert_eq!(data, b"test1");
            true
        });
        assert_eq!(res, Some(true));
        
        let res = consumer.try_consume(|data| {
            assert_eq!(data, b"test2");
            true
        });
        assert_eq!(res, Some(true));
    }

    #[test]
    fn test_mpsc_back_pressure() {
        let (mut producers, mut consumer) = mpsc(2, 2);

        producers[0].try_publish(b"msg1").unwrap();
        producers[1].try_publish(b"msg2").unwrap();
        
        // Buffer full
        assert_eq!(producers[0].try_publish(b"msg3"), Err(Full));

        consumer.try_consume(|_| {}).unwrap();
        
        // Producer can now publish.
        assert!(producers[0].try_publish(b"msg3").is_ok());
    }
}
