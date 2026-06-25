// =============================================================================
// Loom Model-Checking Tests — SPSC Acquire/Release Protocol
// =============================================================================
// These tests use the `loom` crate to exhaustively explore ALL possible thread
// interleavings of our SPSC synchronization protocol. Loom systematically
// schedules every legal ordering of atomic operations across threads,
// guaranteeing that no interleaving can produce incorrect behavior.
//
// We test the PROTOCOL (algorithm) using loom's own atomic primitives rather
// than the production code's std primitives. This proves the memory ordering
// contract is correct for the SPSC handoff pattern:
//
//   Producer: write data → store(write_seq, Release)
//   Consumer: load(write_seq, Acquire) → read data
//   Consumer: done → store(read_seq, Release)
//   Producer: load(read_seq, Acquire) → reuse slot
//
// Why test the protocol rather than the production code?
// Loom requires its own UnsafeCell/Arc/AtomicU64 types (with different APIs)
// to track memory accesses. Testing the protocol directly keeps the loom
// tests focused and avoids invasive refactoring of the production code.
// =============================================================================

use loom::cell::UnsafeCell;
use loom::sync::atomic::{AtomicU64, Ordering};
use loom::sync::Arc;
use loom::thread;

/// Shared state modelling the SPSC protocol's synchronization primitives.
struct SpscProtocol {
    /// Simulates a ring buffer slot's data.
    data: UnsafeCell<u64>,
    /// Producer's committed write sequence (mirrors `write_seq` in spsc.rs).
    write_seq: AtomicU64,
    /// Consumer's committed read sequence (mirrors `read_seq` in spsc.rs).
    read_seq: AtomicU64,
}

// Safety: Access is mediated by atomic operations with Acquire/Release ordering.
unsafe impl Send for SpscProtocol {}
unsafe impl Sync for SpscProtocol {}

/// Test 1: Acquire/Release guarantees data visibility.
///
/// This is the fundamental correctness property of the SPSC queue:
/// when the consumer observes `write_seq >= 1` via an `Acquire` load,
/// it MUST see all data the producer wrote BEFORE its `Release` store.
///
/// Loom exhaustively verifies this across all possible interleavings:
/// - Producer runs first → consumer sees data ✓
/// - Consumer runs first → sees write_seq=0, no data to read ✓
/// - Interleaved execution → Acquire/Release edge prevents stale reads ✓
///
/// If the ordering were `Relaxed` instead of `Release`/`Acquire`, loom
/// would find an interleaving where the consumer sees write_seq=1 but
/// reads stale data (value 0 instead of 42).
#[test]
fn loom_acquire_release_data_visibility() {
    loom::model(|| {
        let shared = Arc::new(SpscProtocol {
            data: UnsafeCell::new(0),
            write_seq: AtomicU64::new(0),
            read_seq: AtomicU64::new(0),
        });

        // --- Producer thread ---
        let p = Arc::clone(&shared);
        let producer = thread::spawn(move || {
            // Step 1: Write data to the slot.
            p.data.with_mut(|ptr| unsafe {
                *ptr = 42;
            });
            // Step 2: Publish with Release ordering.
            // This creates a happens-before edge: all writes above (data=42)
            // are visible to any thread that loads write_seq with Acquire.
            p.write_seq.store(1, Ordering::Release);
        });

        // --- Consumer thread ---
        let c = Arc::clone(&shared);
        let consumer = thread::spawn(move || {
            // Step 3: Check for new data with Acquire ordering.
            let seq = c.write_seq.load(Ordering::Acquire);
            if seq >= 1 {
                // Step 4: Read the data. The Acquire load above guarantees
                // we see the producer's data write (42), not the initial (0).
                c.data.with(|ptr| {
                    let val = unsafe { *ptr };
                    assert_eq!(
                        val, 42,
                        "MEMORY ORDERING BUG: Consumer saw write_seq=1 but \
                         read stale data (got {val}, expected 42). \
                         The Release/Acquire contract is violated."
                    );
                });
            }
            // If seq == 0: consumer ran before producer. No data to read.
            // This is a valid interleaving — no bug.
        });

        producer.join().unwrap();
        consumer.join().unwrap();
    });
}

/// Test 2: Read sequence Release/Acquire guarantees slot reclamation safety.
///
/// This tests the REVERSE synchronization path: the consumer signals it's
/// done with a slot via `read_seq.store(Release)`, and the producer checks
/// via `read_seq.load(Acquire)` before reusing the slot.
///
/// The invariant: if the producer observes `read_seq >= 1` via Acquire,
/// it MUST see that the consumer has finished accessing the slot data.
/// This prevents the producer from overwriting a slot while the consumer
/// is still reading it.
#[test]
fn loom_read_seq_slot_reclaim() {
    loom::model(|| {
        let shared = Arc::new(SpscProtocol {
            data: UnsafeCell::new(0),
            write_seq: AtomicU64::new(0),
            read_seq: AtomicU64::new(0),
        });

        // --- Consumer thread (signals "done") ---
        let c = Arc::clone(&shared);
        let consumer = thread::spawn(move || {
            // Simulate consumer finishing with the slot and writing
            // a "consumed" marker into the data field.
            c.data.with_mut(|ptr| unsafe {
                *ptr = 0xDEAD; // Consumer's "done" state
            });
            // Signal the producer that the slot is free.
            c.read_seq.store(1, Ordering::Release);
        });

        // --- Producer thread (checks before reuse) ---
        let p = Arc::clone(&shared);
        let producer = thread::spawn(move || {
            let seq = p.read_seq.load(Ordering::Acquire);
            if seq >= 1 {
                // The Acquire load guarantees we see the consumer's writes.
                // The consumer has finished (wrote 0xDEAD), so the slot is
                // safe to reuse.
                p.data.with(|ptr| {
                    let val = unsafe { *ptr };
                    assert_eq!(
                        val, 0xDEAD,
                        "MEMORY ORDERING BUG: Producer saw read_seq=1 but \
                         consumer's data write is not visible (got {val:#X}). \
                         The consumer's Release did not synchronize with \
                         the producer's Acquire."
                    );
                });
            }
            // If seq == 0: producer checked before consumer finished.
            // In the real SPSC, the producer would spin/retry. Valid.
        });

        consumer.join().unwrap();
        producer.join().unwrap();
    });
}

/// Test 3: Full SPSC cycle — write, read, reclaim, rewrite.
///
/// Models a complete round-trip through a single-slot SPSC queue:
/// 1. Producer writes value A, publishes (Release on write_seq)
/// 2. Consumer reads value A (Acquire on write_seq), signals done (Release on read_seq)
/// 3. Producer checks reclaim (Acquire on read_seq), writes value B, publishes
/// 4. Consumer reads value B
///
/// This tests the complete synchronization protocol including slot reuse.
#[test]
fn loom_full_spsc_cycle() {
    loom::model(|| {
        let shared = Arc::new(SpscProtocol {
            data: UnsafeCell::new(0),
            write_seq: AtomicU64::new(0),
            read_seq: AtomicU64::new(0),
        });

        // --- Producer ---
        let p = Arc::clone(&shared);
        let producer = thread::spawn(move || {
            // First write: value = 1
            p.data.with_mut(|ptr| unsafe { *ptr = 1 });
            p.write_seq.store(1, Ordering::Release);

            // Wait for consumer to finish (spin on read_seq)
            // Loom will explore all orderings of this spin.
            loop {
                if p.read_seq.load(Ordering::Acquire) >= 1 {
                    break;
                }
                loom::thread::yield_now();
            }

            // Second write (slot reuse): value = 2
            p.data.with_mut(|ptr| unsafe { *ptr = 2 });
            p.write_seq.store(2, Ordering::Release);
        });

        // --- Consumer ---
        let c = Arc::clone(&shared);
        let consumer = thread::spawn(move || {
            // Read first value
            loop {
                if c.write_seq.load(Ordering::Acquire) >= 1 {
                    break;
                }
                loom::thread::yield_now();
            }
            c.data.with(|ptr| {
                let val = unsafe { *ptr };
                assert_eq!(val, 1, "First read: expected 1, got {val}");
            });
            c.read_seq.store(1, Ordering::Release);

            // Read second value (reused slot)
            loop {
                if c.write_seq.load(Ordering::Acquire) >= 2 {
                    break;
                }
                loom::thread::yield_now();
            }
            c.data.with(|ptr| {
                let val = unsafe { *ptr };
                assert_eq!(val, 2, "Second read (reused slot): expected 2, got {val}");
            });
            c.read_seq.store(2, Ordering::Release);
        });

        producer.join().unwrap();
        consumer.join().unwrap();
    });
}
