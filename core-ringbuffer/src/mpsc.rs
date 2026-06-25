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
// Producer
// =============================================================================

pub struct Producer {
    buffer: Arc<RingBuffer<MpscSlot>>,
    claim_seq: Arc<Sequence>,
    read_seq: Arc<Sequence>,
    cached_read_seq: u64,
}

unsafe impl Send for Producer {}

impl Producer {
    /// Attempts to publish a payload into the ring buffer.
    ///
    /// If the buffer is full, returns `Err(Full)`.
    /// Operates using a wait-free `fetch_add` to claim the sequence, but uses
    /// a CAS loop to handle strict back-pressure against the single consumer.
    pub fn try_publish(&mut self, data: &[u8]) -> Result<(), Full> {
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

            // Attempt to claim the sequence. We use `compare_exchange_weak` for
            // maximum throughput on x86/ARM under high contention.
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

        // We have exclusively claimed `sequence`. We can safely mutate the slot.
        let index = self.buffer.index(sequence);
        unsafe {
            let slot_ptr = self.buffer.slot_mut(index);
            let slot = (&mut *slot_ptr).assume_init_mut();
            
            slot.write_bytes(data);
            
            // Publish the slot!
            // Release ordering ensures the payload writes are visible to the consumer.
            slot.published_seq.store(sequence, Ordering::Release);
        }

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
    /// Attempts to consume the next available payload without blocking.
    pub fn try_consume<R>(&mut self, f: impl FnOnce(&[u8]) -> R) -> Option<R> {
        let index = self.buffer.index(self.next_read);
        
        let result = unsafe {
            let slot_ptr = self.buffer.slot(index);
            let slot = (&*slot_ptr).assume_init_ref();
            
            // Check if the slot we want has been fully published by a producer.
            let published = slot.published_seq.load(Ordering::Acquire);
            if published != self.next_read {
                return None;
            }
            
            f(slot.data())
        };

        self.next_read += 1;
        self.read_seq.store(self.next_read, Ordering::Release);

        Some(result)
    }

    /// Consumes the next available payload, blocking if it is not yet available.
    pub fn consume_blocking<R>(&mut self, f: impl FnOnce(&[u8]) -> R) -> R {
        let index = self.buffer.index(self.next_read);
        
        let result = unsafe {
            let slot_ptr = self.buffer.slot(index);
            let slot = (&*slot_ptr).assume_init_ref();
            
            // Wait for the specific slot to be published using the configured wait strategy.
            self.wait_strategy.wait_for(|| {
                slot.published_seq.load(Ordering::Acquire) == self.next_read
            });
            
            f(slot.data())
        };

        self.next_read += 1;
        self.read_seq.store(self.next_read, Ordering::Release);

        result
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
