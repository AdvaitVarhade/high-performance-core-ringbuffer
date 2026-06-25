// =============================================================================
// RingBuffer<T> — Pre-Allocated Circular Buffer with Power-of-Two Sizing
// =============================================================================
// The `RingBuffer` is the core memory structure of the Disruptor-style SPSC
// queue. It pre-allocates a fixed array of slots at initialization, ensuring
// ZERO heap allocation on the hot path.
//
// Power-of-Two Capacity:
//   The capacity MUST be a power of two. This enables O(1) index calculation
//   via bitwise AND masking instead of expensive modulo division:
//
//     slot_index = sequence & (capacity - 1)    ← 1 CPU cycle (bitwise AND)
//     slot_index = sequence % capacity           ← 20-40 CPU cycles (division)
//
//   For a ring buffer processing 100M+ events/sec, this saves ~2 billion
//   CPU cycles per second.
//
// Slot Storage:
//   Each slot uses `UnsafeCell<MaybeUninit<T>>`:
//   - `UnsafeCell`: Enables interior mutability for concurrent producer/consumer
//     access (required for Cycle 3 lock-free synchronization).
//   - `MaybeUninit`: Slots are logically uninitialized until the producer
//     writes to them. This avoids requiring `T: Default` and prevents
//     unnecessary initialization of the entire buffer at startup.
// =============================================================================

use std::cell::UnsafeCell;
use std::mem::MaybeUninit;

/// A pre-allocated, fixed-capacity circular buffer with power-of-two sizing.
///
/// `RingBuffer<T>` provides the raw memory substrate for the SPSC queue.
/// It handles:
/// - Slot storage with pre-allocation (no hot-path allocation)
/// - O(1) index calculation via bitwise masking
/// - Capacity validation (power-of-two enforcement)
///
/// # Thread Safety
/// The buffer itself is `Send + Sync` when `T: Send`. The `UnsafeCell`
/// wrappers are accessed only through `unsafe` methods — callers must
/// enforce exclusive access semantics via atomic sequence coordination
/// (implemented in Cycle 3).
///
/// # Example Index Calculation
/// ```text
/// capacity = 8, mask = 0b0000_0111
///
/// sequence  0 → index 0  (0b0000 & 0b0111 = 0b0000)
/// sequence  5 → index 5  (0b0101 & 0b0111 = 0b0101)
/// sequence  7 → index 7  (0b0111 & 0b0111 = 0b0111)
/// sequence  8 → index 0  (0b1000 & 0b0111 = 0b0000)  ← wraps!
/// sequence 15 → index 7  (0b1111 & 0b0111 = 0b0111)
/// sequence 16 → index 0  (0b10000 & 0b0111 = 0b0000) ← wraps again!
/// ```
pub struct RingBuffer<T> {
    /// Pre-allocated slot array.
    /// - `UnsafeCell`: Interior mutability for concurrent access
    /// - `MaybeUninit`: Slots start uninitialized — no `T: Default` bound needed
    buffer: Box<[UnsafeCell<MaybeUninit<T>>]>,

    /// Bitmask for O(1) index calculation: `slot_index = sequence & mask`.
    /// Always equal to `capacity - 1`. Pre-computed to avoid per-access subtraction.
    mask: u64,

    /// Buffer capacity (always a power of two).
    capacity: usize,
}

// Safety: RingBuffer can be sent across threads when T is Send.
// The UnsafeCell slots are only accessed through unsafe methods that require
// the caller to guarantee exclusive access (via atomic coordination in Cycle 3).
unsafe impl<T: Send> Send for RingBuffer<T> {}
unsafe impl<T: Send> Sync for RingBuffer<T> {}

impl<T> RingBuffer<T> {
    /// Creates a new `RingBuffer` with the given capacity.
    ///
    /// All slots are pre-allocated but logically uninitialized. This is the
    /// ONLY allocation point in the ring buffer's lifetime — no further heap
    /// allocation occurs during read/write operations.
    ///
    /// # Panics
    /// - If `capacity` is zero.
    /// - If `capacity` is not a power of two.
    ///
    /// # Examples
    /// ```
    /// use core_ringbuffer::buffer::RingBuffer;
    /// let rb: RingBuffer<u64> = RingBuffer::new(1024); // OK: 2^10
    /// ```
    pub fn new(capacity: usize) -> Self {
        assert!(
            capacity > 0,
            "RingBuffer capacity must be greater than zero"
        );
        assert!(
            capacity.is_power_of_two(),
            "RingBuffer capacity must be a power of two, got: {capacity}"
        );

        // Pre-allocate all slots. This is the only heap allocation.
        // Each slot is wrapped in UnsafeCell (for interior mutability)
        // and MaybeUninit (no initialization required).
        let buffer: Vec<UnsafeCell<MaybeUninit<T>>> = (0..capacity)
            .map(|_| UnsafeCell::new(MaybeUninit::uninit()))
            .collect();

        Self {
            buffer: buffer.into_boxed_slice(),
            mask: (capacity - 1) as u64,
            capacity,
        }
    }

    /// Returns the buffer capacity (always a power of two).
    #[inline]
    pub fn capacity(&self) -> usize {
        self.capacity
    }

    /// Returns the bitmask used for O(1) index calculation.
    ///
    /// Equal to `capacity - 1`. Used as: `slot_index = sequence & mask`.
    #[inline]
    pub fn mask(&self) -> u64 {
        self.mask
    }

    /// Calculates the slot index for a given sequence number.
    ///
    /// Uses bitwise AND masking for O(1) performance:
    /// `slot_index = sequence & (capacity - 1)`
    ///
    /// This is mathematically equivalent to `sequence % capacity` but
    /// executes in a single CPU cycle (bitwise AND) instead of the
    /// 20-40 cycle latency of integer division.
    #[inline]
    pub fn index(&self, sequence: u64) -> usize {
        (sequence & self.mask) as usize
    }

    /// Returns a raw const pointer to the slot at the given index.
    ///
    /// # Safety
    /// - `index` must be less than `capacity`.
    /// - The caller must ensure no concurrent writer is modifying this slot.
    /// - The slot data may be uninitialized if it hasn't been written to.
    #[inline]
    pub unsafe fn slot(&self, index: usize) -> *const MaybeUninit<T> {
        debug_assert!(index < self.capacity, "slot index {index} out of bounds (capacity: {})", self.capacity);
        self.buffer[index].get() as *const MaybeUninit<T>
    }

    /// Returns a raw mutable pointer to the slot at the given index.
    ///
    /// # Safety
    /// - `index` must be less than `capacity`.
    /// - The caller must ensure exclusive write access to this slot.
    ///   In the SPSC pattern, this is guaranteed by the producer being the
    ///   only writer and using atomic sequence coordination to ensure the
    ///   consumer is not reading the same slot.
    #[inline]
    pub unsafe fn slot_mut(&self, index: usize) -> *mut MaybeUninit<T> {
        debug_assert!(index < self.capacity, "slot index {index} out of bounds (capacity: {})", self.capacity);
        self.buffer[index].get()
    }
}

// =============================================================================
// Unit Tests — RingBuffer
// =============================================================================
#[cfg(test)]
mod tests {
    use super::*;
    use std::mem;

    // ── Power-of-Two Enforcement ──────────────────────────────────────────

    #[test]
    fn test_valid_power_of_two_capacities() {
        // All powers of two from 1 to 2^20 should succeed.
        for exp in 0..=20 {
            let cap = 1_usize << exp;
            let rb: RingBuffer<u64> = RingBuffer::new(cap);
            assert_eq!(rb.capacity(), cap);
        }
    }

    #[test]
    #[should_panic(expected = "power of two")]
    fn test_panic_on_non_power_of_two_3() {
        let _rb: RingBuffer<u64> = RingBuffer::new(3);
    }

    #[test]
    #[should_panic(expected = "power of two")]
    fn test_panic_on_non_power_of_two_5() {
        let _rb: RingBuffer<u64> = RingBuffer::new(5);
    }

    #[test]
    #[should_panic(expected = "power of two")]
    fn test_panic_on_non_power_of_two_6() {
        let _rb: RingBuffer<u64> = RingBuffer::new(6);
    }

    #[test]
    #[should_panic(expected = "power of two")]
    fn test_panic_on_non_power_of_two_7() {
        let _rb: RingBuffer<u64> = RingBuffer::new(7);
    }

    #[test]
    #[should_panic(expected = "power of two")]
    fn test_panic_on_non_power_of_two_100() {
        let _rb: RingBuffer<u64> = RingBuffer::new(100);
    }

    #[test]
    #[should_panic(expected = "greater than zero")]
    fn test_panic_on_zero_capacity() {
        let _rb: RingBuffer<u64> = RingBuffer::new(0);
    }

    // ── Capacity & Mask Verification ──────────────────────────────────────

    #[test]
    fn test_mask_equals_capacity_minus_one() {
        for exp in 0..=16 {
            let cap = 1_usize << exp;
            let rb: RingBuffer<u64> = RingBuffer::new(cap);
            assert_eq!(rb.mask(), (cap - 1) as u64);
        }
    }

    #[test]
    fn test_capacity_1() {
        let rb: RingBuffer<u64> = RingBuffer::new(1);
        assert_eq!(rb.capacity(), 1);
        assert_eq!(rb.mask(), 0);
    }

    #[test]
    fn test_capacity_1024() {
        let rb: RingBuffer<u64> = RingBuffer::new(1024);
        assert_eq!(rb.capacity(), 1024);
        assert_eq!(rb.mask(), 1023);
    }

    // ── Bitwise Masking (Index Calculation) ───────────────────────────────

    #[test]
    fn test_index_wraps_at_capacity() {
        let rb: RingBuffer<u64> = RingBuffer::new(8);

        // First pass through the ring
        assert_eq!(rb.index(0), 0);
        assert_eq!(rb.index(1), 1);
        assert_eq!(rb.index(7), 7);

        // Wrap point
        assert_eq!(rb.index(8), 0);  // 8 & 7 = 0
        assert_eq!(rb.index(9), 1);  // 9 & 7 = 1
        assert_eq!(rb.index(15), 7); // 15 & 7 = 7

        // Second wrap
        assert_eq!(rb.index(16), 0); // 16 & 7 = 0
    }

    #[test]
    fn test_index_equivalence_to_modulo() {
        let rb: RingBuffer<u64> = RingBuffer::new(256);

        // Verify bitwise AND produces identical results to modulo
        // across a range of sequence numbers.
        for seq in 0..10_000_u64 {
            assert_eq!(
                rb.index(seq),
                (seq % 256) as usize,
                "Bitwise mask diverged from modulo at sequence {seq}"
            );
        }
    }

    #[test]
    fn test_index_large_sequence_numbers() {
        let rb: RingBuffer<u64> = RingBuffer::new(1024);

        // Even at extreme sequence values, masking must work correctly.
        assert_eq!(rb.index(u64::MAX), 1023);     // MAX & 1023
        assert_eq!(rb.index(u64::MAX - 1), 1022); // (MAX-1) & 1023
        assert_eq!(rb.index(1_000_000_000), 1_000_000_000 % 1024);
    }

    #[test]
    fn test_index_capacity_one() {
        let rb: RingBuffer<u64> = RingBuffer::new(1);

        // With capacity 1, every sequence maps to index 0.
        assert_eq!(rb.index(0), 0);
        assert_eq!(rb.index(1), 0);
        assert_eq!(rb.index(u64::MAX), 0);
    }

    // ── Slot Access ──────────────────────────────────────────────────────

    #[test]
    fn test_slot_write_and_read() {
        let rb: RingBuffer<u64> = RingBuffer::new(8);

        unsafe {
            // Write to slot 0
            let ptr = rb.slot_mut(0);
            (*ptr).write(42_u64);

            // Read it back
            let val = (*rb.slot(0)).assume_init();
            assert_eq!(val, 42);
        }
    }

    #[test]
    fn test_slot_write_all_positions() {
        let rb: RingBuffer<u64> = RingBuffer::new(8);

        unsafe {
            // Write unique values to all slots
            for i in 0..8_usize {
                let ptr = rb.slot_mut(i);
                (*ptr).write(i as u64 * 100);
            }

            // Read them all back
            for i in 0..8_usize {
                let val = (*rb.slot(i)).assume_init();
                assert_eq!(val, i as u64 * 100);
            }
        }
    }

    // ── Memory Layout ────────────────────────────────────────────────────

    #[test]
    fn test_ringbuffer_is_send_sync() {
        // Compile-time verification that RingBuffer<u64> is Send + Sync.
        fn assert_send_sync<T: Send + Sync>() {}
        assert_send_sync::<RingBuffer<u64>>();
    }

    #[test]
    fn test_ringbuffer_struct_size_is_reasonable() {
        // The RingBuffer struct itself (not the heap buffer) should be small:
        // Box pointer (8) + mask (8) + capacity (8) = 24 bytes minimum.
        // May be slightly larger due to padding but should stay under a cache line.
        let size = mem::size_of::<RingBuffer<u64>>();
        assert!(
            size <= 64,
            "RingBuffer struct is unexpectedly large: {size} bytes. \
             It should fit within a single cache line."
        );
    }
}
