// =============================================================================
// SPMC Queue — Lock-Free Single-Producer/Multi-Consumer Queue
// =============================================================================
// This module implements a Single-Producer/Multi-Consumer ring buffer.
// It uses a `SequenceBarrier` for consumers to track the producer's write head,
// and the producer tracks an array of consumer read heads to enforce strict
// back-pressure without overwriting unread slots.
// =============================================================================

use std::sync::atomic::Ordering;
use std::sync::Arc;

use crate::buffer::RingBuffer;
use crate::sequence::Sequence;
use crate::spsc::{Full, Slot};
use crate::wait::{BusySpin, WaitStrategy};

// =============================================================================
// Producer — Write-Side Handle
// =============================================================================

/// The write-side handle of the SPMC queue.
pub struct Producer {
    buffer: Arc<RingBuffer<Slot>>,
    write_seq: Arc<Sequence>,
    next_write: u64,
    cached_read_seq: u64,
    consumer_seqs: Vec<Arc<Sequence>>,
}

impl Producer {
    /// Attempts to publish a byte payload into the next available slot.
    ///
    /// # Returns
    /// - `Ok(())` — Payload written and published.
    /// - `Err(Full)` — Ring buffer is full; the slowest consumer hasn't freed slots.
    pub fn try_publish(&mut self, data: &[u8]) -> Result<(), Full> {
        let capacity = self.buffer.capacity() as u64;

        if self.next_write - self.cached_read_seq >= capacity {
            let mut min_seq = u64::MAX;

            for seq in self.consumer_seqs.iter() {
                let val = seq.load(Ordering::Relaxed);
                if val < min_seq {
                    min_seq = val;
                }
            }

            if !self.consumer_seqs.is_empty() {
                std::sync::atomic::fence(Ordering::Acquire);
                self.cached_read_seq = min_seq;
            } else {
                self.cached_read_seq = self.next_write;
            }

            if self.next_write - self.cached_read_seq >= capacity {
                return Err(Full);
            }
        }

        let index = self.buffer.index(self.next_write);
        unsafe {
            let slot_ptr = self.buffer.slot_mut(index);
            let slot = (&mut *slot_ptr).assume_init_mut();
            slot.write_bytes(data);
        }

        self.next_write += 1;
        self.write_seq.store(self.next_write, Ordering::Release);

        Ok(())
    }

    #[inline]
    pub fn capacity(&self) -> usize {
        self.buffer.capacity()
    }
}

// =============================================================================
// Consumer
// =============================================================================

pub struct Consumer<W: WaitStrategy> {
    buffer: Arc<RingBuffer<Slot>>,
    read_seq: Arc<Sequence>,
    next_read: u64,
    write_seq: Arc<Sequence>,
    wait_strategy: W,
}

unsafe impl<W: WaitStrategy> Send for Consumer<W> {}

impl<W: WaitStrategy> Consumer<W> {
    /// Attempts to consume the next available payload.
    ///
    /// If data is available, calls `f` with the raw bytes from the slot and
    /// returns `Some(R)`. If the buffer is empty, returns `None` without blocking.
    ///
    /// The byte slice passed to `f` points directly into the ring buffer's
    /// pre-allocated memory. Because the producer tracks all consumer read
    /// sequences, it will never overwrite this slot while the callback is running.
    pub fn try_consume<R>(&mut self, f: impl FnOnce(&[u8]) -> R) -> Option<R> {
        if self.next_read >= self.write_seq.load(Ordering::Acquire) {
            return None;
        }

        let index = self.buffer.index(self.next_read);
        let result = unsafe {
            let slot_ptr = self.buffer.slot(index);
            let slot = (&*slot_ptr).assume_init_ref();
            f(slot.data())
        };

        self.next_read += 1;
        self.read_seq.store(self.next_read, Ordering::Release);

        Some(result)
    }

    /// Consumes the next available payload, blocking if it is not yet available.
    pub fn consume_blocking<R>(&mut self, f: impl FnOnce(&[u8]) -> R) -> R {
        let index = self.buffer.index(self.next_read);

        self.wait_strategy.wait_for(|| {
            self.write_seq.load(Ordering::Acquire) > self.next_read
        });

        let result = unsafe {
            let slot_ptr = self.buffer.slot(index);
            let slot = (&*slot_ptr).assume_init_ref();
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
// Factory Functions
// =============================================================================

/// Creates a new SPMC queue using the default BusySpin wait strategy.
pub fn spmc(capacity: usize, num_consumers: usize) -> (Producer, Vec<Consumer<BusySpin>>) {
    spmc_with_wait(capacity, num_consumers, || BusySpin)
}

/// Creates a new SPMC queue using a custom wait strategy factory.
pub fn spmc_with_wait<W: WaitStrategy, F: FnMut() -> W>(
    capacity: usize,
    num_consumers: usize,
    mut wait_strategy_factory: F,
) -> (Producer, Vec<Consumer<W>>) {
    let buffer = RingBuffer::<Slot>::new(capacity);

    for i in 0..capacity {
        unsafe {
            let ptr = buffer.slot_mut(i);
            (&mut *ptr).write(Slot::new());
        }
    }

    let buffer = Arc::new(buffer);
    let write_seq = Arc::new(Sequence::new(0));

    let mut consumer_seqs = Vec::with_capacity(num_consumers);
    let mut consumers = Vec::with_capacity(num_consumers);

    for _ in 0..num_consumers {
        let r_seq = Arc::new(Sequence::new(0));
        consumer_seqs.push(Arc::clone(&r_seq));

        consumers.push(Consumer {
            buffer: Arc::clone(&buffer),
            read_seq: Arc::clone(&r_seq),
            next_read: 0,
            write_seq: Arc::clone(&write_seq),
            wait_strategy: wait_strategy_factory(),
        });
    }

    let producer = Producer {
        buffer,
        write_seq,
        next_write: 0,
        cached_read_seq: 0,
        consumer_seqs,
    };

    (producer, consumers)
}

// =============================================================================
// Unit Tests
// =============================================================================
#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_spmc_basic_publish_consume() {
        let (mut producer, mut consumers) = spmc(4, 2);

        producer.try_publish(b"test").unwrap();

        for consumer in consumers.iter_mut() {
            let res = consumer.try_consume(|data| {
                assert_eq!(data, b"test");
                true
            });
            assert_eq!(res, Some(true));
        }
    }

    #[test]
    fn test_spmc_back_pressure() {
        let (mut producer, mut consumers) = spmc(2, 2);

        producer.try_publish(b"msg1").unwrap();
        producer.try_publish(b"msg2").unwrap();
        assert_eq!(producer.try_publish(b"msg3"), Err(Full)); // Buffer full

        // Consumer 0 reads one, but Consumer 1 hasn't read any.
        // Producer should still be blocked.
        consumers[0].try_consume(|_| {}).unwrap();
        assert_eq!(producer.try_publish(b"msg3"), Err(Full));

        // Consumer 1 reads one. Now slot 0 is free for both!
        consumers[1].try_consume(|_| {}).unwrap();
        
        // Producer can now publish.
        assert!(producer.try_publish(b"msg3").is_ok());
    }
}
