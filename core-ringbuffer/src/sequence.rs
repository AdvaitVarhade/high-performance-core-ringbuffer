// =============================================================================
// Sequence — Cache-Line Aligned Atomic Sequence Counter
// =============================================================================
// The `Sequence` is the fundamental synchronization primitive of the Disruptor
// pattern. It wraps an `AtomicU64` that tracks the current position in the ring
// buffer for either the producer or consumer.
//
// CRITICAL LAYOUT REQUIREMENT:
// Each `Sequence` MUST occupy exactly one CPU cache line (64 bytes). When the
// producer's sequence counter and consumer's sequence counter are adjacent in
// memory, they must NOT share a cache line. If they did, writing one would
// invalidate the other's L1/L2 cache entry via the MESI/MOESI coherence
// protocol — a phenomenon called "false sharing" that causes 10-100x latency
// degradation on modern Intel/AMD CPUs.
//
// Memory Layout:
// ┌──────────────────────────────────────────────────────────────────┐
// │ AtomicU64 (8 bytes) │ implicit padding (56 bytes)               │
// └──────────────────────────────────────────────────────────────────┘
// ◄────────────────── 64 bytes (1 cache line) ──────────────────────►
// =============================================================================

use std::sync::atomic::{AtomicU64, Ordering};

/// A cache-line-padded atomic sequence counter.
///
/// Wraps an `AtomicU64` and forces 64-byte alignment to prevent false sharing.
/// Used as the building block for producer/consumer position tracking in the
/// SPSC ring buffer.
///
/// # Hardware Sympathy
/// On x86-64, a cache line is 64 bytes. The `align(64)` attribute ensures:
/// - No two `Sequence` values share the same cache line
/// - Atomic loads/stores hit a single cache line (no split-line access)
/// - Prefetcher can predict access patterns for sequential counters
#[repr(C, align(64))]
pub struct Sequence {
    value: AtomicU64,
    // Padding to 64 bytes is implicit due to `align(64)`.
    // The compiler inserts 56 bytes of padding after `value`.
}

impl Sequence {
    /// Creates a new `Sequence` initialized to the given value.
    ///
    /// Typically initialized to `0` for a fresh producer/consumer, or to
    /// `u64::MAX` (wrapping sentinel) for gating sequences that should not
    /// block initial writes.
    #[inline]
    pub const fn new(initial: u64) -> Self {
        Self {
            value: AtomicU64::new(initial),
        }
    }

    /// Atomically loads the current sequence value.
    ///
    /// # Ordering
    /// Callers specify the memory ordering. For SPSC:
    /// - Consumer reads producer's sequence with `Acquire`
    /// - Producer reads consumer's sequence with `Acquire`
    #[inline]
    pub fn load(&self, ordering: Ordering) -> u64 {
        self.value.load(ordering)
    }

    /// Atomically stores a new sequence value.
    ///
    /// # Ordering
    /// Callers specify the memory ordering. For SPSC:
    /// - Producer publishes with `Release` (makes prior writes visible)
    /// - Consumer advances with `Release` (signals slot is free for reuse)
    #[inline]
    pub fn store(&self, val: u64, order: Ordering) {
        self.value.store(val, order);
    }

    /// Performs a compare-and-swap operation on the sequence.
    #[inline]
    pub fn compare_exchange_weak(
        &self,
        current: u64,
        new: u64,
        success: Ordering,
        failure: Ordering,
    ) -> Result<u64, u64> {
        self.value
            .compare_exchange_weak(current, new, success, failure)
    }

    /// Non-atomic access to the sequence value.
    ///
    /// Only safe when the caller has exclusive (`&mut`) access, which
    /// guarantees no concurrent readers/writers exist. Useful for
    /// initialization and single-threaded testing.
    #[inline]
    pub fn get_mut(&mut self) -> u64 {
        *self.value.get_mut()
    }
}

impl Default for Sequence {
    fn default() -> Self {
        Self::new(0)
    }
}

// =============================================================================
// Cursor — Typed Position Tracker
// =============================================================================
// A `Cursor` is semantically a `Sequence` bound to a specific role in the
// ring buffer (producer write head, consumer read head, or gating dependency).
//
// It shares the same cache-line-aligned memory layout but provides type-level
// distinction to prevent accidentally mixing up producer and consumer positions
// at the API boundary.
// =============================================================================

/// A cache-line-aligned position tracker for the ring buffer.
///
/// `Cursor` wraps a [`Sequence`] and provides the same atomic operations,
/// but exists as a separate type to enable type-safe API design:
///
/// ```text
/// Producer uses: Cursor (write position)
/// Consumer uses: Cursor (read position)
/// ```
///
/// Both are cache-line padded to prevent false sharing when placed in the
/// same struct (e.g., `RingBuffer` containing both producer and consumer cursors).
#[repr(C, align(64))]
pub struct Cursor {
    sequence: Sequence,
}

impl Cursor {
    /// Creates a new `Cursor` initialized to the given position.
    #[inline]
    pub const fn new(initial: u64) -> Self {
        Self {
            sequence: Sequence::new(initial),
        }
    }

    /// Atomically loads the current cursor position.
    #[inline]
    pub fn load(&self, ordering: Ordering) -> u64 {
        self.sequence.load(ordering)
    }

    /// Atomically stores a new cursor position.
    #[inline]
    pub fn store(&self, val: u64, ordering: Ordering) {
        self.sequence.store(val, ordering);
    }

    /// Non-atomic access to the cursor position (requires `&mut self`).
    #[inline]
    pub fn get_mut(&mut self) -> u64 {
        self.sequence.get_mut()
    }
}

impl Default for Cursor {
    fn default() -> Self {
        Self::new(0)
    }
}

// =============================================================================
// Unit Tests — Sequence & Cursor
// =============================================================================
#[cfg(test)]
mod tests {
    use super::*;
    use std::mem;
    use std::sync::atomic::Ordering::SeqCst; // Only in tests, not hot path

    // ── Layout & Alignment Tests ──────────────────────────────────────────

    /// Verify `Sequence` is exactly 64 bytes (one cache line).
    #[test]
    fn test_sequence_size_is_cache_line() {
        assert_eq!(
            mem::size_of::<Sequence>(),
            64,
            "Sequence must be exactly 64 bytes to fill one cache line"
        );
    }

    /// Verify `Sequence` has 64-byte alignment.
    #[test]
    fn test_sequence_alignment_is_cache_line() {
        assert_eq!(
            mem::align_of::<Sequence>(),
            64,
            "Sequence must be 64-byte aligned to prevent false sharing"
        );
    }

    /// Verify `Cursor` is exactly 64 bytes.
    #[test]
    fn test_cursor_size_is_cache_line() {
        assert_eq!(
            mem::size_of::<Cursor>(),
            64,
            "Cursor must be exactly 64 bytes to fill one cache line"
        );
    }

    /// Verify `Cursor` has 64-byte alignment.
    #[test]
    fn test_cursor_alignment_is_cache_line() {
        assert_eq!(
            mem::align_of::<Cursor>(),
            64,
            "Cursor must be 64-byte aligned to prevent false sharing"
        );
    }

    /// Verify two adjacent Sequences do NOT share a cache line.
    /// This is the actual false-sharing prevention test.
    #[test]
    fn test_adjacent_sequences_no_false_sharing() {
        let sequences = [Sequence::new(0), Sequence::new(0)];
        let addr_0 = &sequences[0] as *const Sequence as usize;
        let addr_1 = &sequences[1] as *const Sequence as usize;

        assert_eq!(
            addr_1 - addr_0,
            64,
            "Adjacent Sequences must be exactly 64 bytes apart \
             (one per cache line). Got {} bytes.",
            addr_1 - addr_0
        );
    }

    // ── Functional Tests ──────────────────────────────────────────────────

    #[test]
    fn test_sequence_new_and_load() {
        let seq = Sequence::new(42);
        assert_eq!(seq.load(SeqCst), 42);
    }

    #[test]
    fn test_sequence_store_and_load() {
        let seq = Sequence::new(0);
        seq.store(999, SeqCst);
        assert_eq!(seq.load(SeqCst), 999);
    }

    #[test]
    fn test_sequence_get_mut() {
        let mut seq = Sequence::new(7);
        assert_eq!(seq.get_mut(), 7);
    }

    #[test]
    fn test_sequence_default() {
        let seq = Sequence::default();
        assert_eq!(seq.load(SeqCst), 0);
    }

    #[test]
    fn test_cursor_new_and_load() {
        let cursor = Cursor::new(100);
        assert_eq!(cursor.load(SeqCst), 100);
    }

    #[test]
    fn test_cursor_store_and_load() {
        let cursor = Cursor::new(0);
        cursor.store(500, SeqCst);
        assert_eq!(cursor.load(SeqCst), 500);
    }

    #[test]
    fn test_cursor_get_mut() {
        let mut cursor = Cursor::new(33);
        assert_eq!(cursor.get_mut(), 33);
    }

    #[test]
    fn test_cursor_default() {
        let cursor = Cursor::default();
        assert_eq!(cursor.load(SeqCst), 0);
    }

    /// Verify `Sequence` works at u64 boundary values.
    #[test]
    fn test_sequence_boundary_values() {
        let seq = Sequence::new(u64::MAX);
        assert_eq!(seq.load(SeqCst), u64::MAX);

        seq.store(u64::MAX - 1, SeqCst);
        assert_eq!(seq.load(SeqCst), u64::MAX - 1);

        seq.store(0, SeqCst);
        assert_eq!(seq.load(SeqCst), 0);
    }
}
