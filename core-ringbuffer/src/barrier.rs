// =============================================================================
// Sequence Barrier — Dependency Tracking for Lock-Free Topologies
// =============================================================================
// A Sequence Barrier is the gatekeeper for consumers. It allows a consumer to
// wait for a specific sequence number to become available, tracking dependencies
// without locks or condition variables.
//
// In our SPMC topology, all consumers share a single SequenceBarrier that points
// to the producer's `write_seq`. By calling `wait_for(sequence)`, a consumer
// blocks until the producer has published that sequence.
// =============================================================================

use crate::sequence::Sequence;
use std::sync::atomic::Ordering;
use std::sync::Arc;

/// A lock-free barrier that tracks a dependent sequence.
///
/// Consumers use this to wait for the producer (or upstream consumers in
/// pipeline topologies) to reach a target sequence number before proceeding.
pub struct SequenceBarrier {
    /// The upstream sequence this barrier is tracking (e.g., the producer's `write_seq`).
    dependent_sequence: Arc<Sequence>,
}

impl SequenceBarrier {
    /// Creates a new SequenceBarrier tracking the provided sequence.
    pub fn new(dependent_sequence: Arc<Sequence>) -> Self {
        Self { dependent_sequence }
    }

    /// Blocks until the dependent sequence reaches or exceeds `target`.
    ///
    /// Uses `Ordering::Acquire` memory semantics to ensure that all data written
    /// by the upstream thread prior to publishing the sequence is visible to this thread.
    ///
    /// # Returns
    /// The actual available sequence number, which may be greater than `target`.
    /// This allows the caller to process a batch of events without re-checking
    /// the barrier.
    ///
    /// # Wait Strategy
    /// Currently implements a busy-spin wait. Future increments will introduce
    /// dynamic wait strategies (Yield, Sleep, Block).
    #[inline]
    pub fn wait_for(&self, target: u64) -> u64 {
        loop {
            let available = self.dependent_sequence.load(Ordering::Acquire);
            if available >= target {
                return available;
            }
            std::hint::spin_loop();
        }
    }

    /// Returns the currently available sequence number without blocking.
    ///
    /// Uses `Ordering::Acquire` memory semantics.
    #[inline]
    pub fn available(&self) -> u64 {
        self.dependent_sequence.load(Ordering::Acquire)
    }
}

// =============================================================================
// Unit Tests
// =============================================================================
#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::Ordering;
    use std::thread;
    use std::time::Duration;

    #[test]
    fn test_barrier_immediate_return() {
        let seq = Arc::new(Sequence::new(5));
        let barrier = SequenceBarrier::new(seq);

        // Sequence is already at 5, so waiting for 3 should return 5 immediately
        assert_eq!(barrier.wait_for(3), 5);
        assert_eq!(barrier.wait_for(5), 5);
    }

    #[test]
    fn test_barrier_blocks_until_published() {
        let seq = Arc::new(Sequence::new(0));
        let barrier = SequenceBarrier::new(Arc::clone(&seq));

        let producer_handle = thread::spawn(move || {
            thread::sleep(Duration::from_millis(10));
            seq.store(10, Ordering::Release);
        });

        // This will block until the background thread stores 10
        let available = barrier.wait_for(5);
        assert_eq!(available, 10);

        producer_handle.join().unwrap();
    }
}
