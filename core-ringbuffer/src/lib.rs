// =============================================================================
// core-ringbuffer — Ultra-Low-Latency SPSC Ring Buffer Library
// =============================================================================
// This crate implements a lock-free Single-Producer/Single-Consumer ring buffer
// designed for transporting FlatBuffers payloads with zero-copy semantics.
//
// Increment 1 builds this from the ground up across 4 execution cycles:
//   Cycle 1: FlatBuffers schema & code generation ✅
//   Cycle 2: SPSC memory layout & core architecture ✅
//   Cycle 3: Lock-free synchronization & FlatBuffers integration ← CURRENT
//   Cycle 4: Concurrency validation & benchmarking
// =============================================================================

// ---------------------------------------------------------------------------
// Module: FlatBuffers generated code (Cycle 1)
// ---------------------------------------------------------------------------
#[allow(unused_imports)]
#[allow(dead_code)]
#[allow(clippy::all)]
#[path = "event_generated.rs"]
pub mod event_generated;

// ---------------------------------------------------------------------------
// Module: Cache-line aligned atomic sequence counters (Cycle 2)
// ---------------------------------------------------------------------------
pub mod sequence;

// ---------------------------------------------------------------------------
// Module: Dynamic Adaptive Wait Strategy (Increment 4)
// ---------------------------------------------------------------------------
pub mod wait;

// ---------------------------------------------------------------------------
// Module: Lock-free sequence barrier for dependency tracking (Cycle 1, Increment 2)
// ---------------------------------------------------------------------------
pub mod barrier;

// ---------------------------------------------------------------------------
// Module: Pre-allocated ring buffer with power-of-two capacity (Cycle 2)
// ---------------------------------------------------------------------------
pub mod buffer;

// ---------------------------------------------------------------------------
// Module: Lock-free SPSC queue with FlatBuffers integration (Cycle 3)
// ---------------------------------------------------------------------------
// Ties together Sequence + RingBuffer into a complete lock-free queue.
// Producer publishes with Release ordering; Consumer reads with Acquire.
// FlatBuffers payloads are deserialized zero-copy from ring buffer slots.
// ---------------------------------------------------------------------------
pub mod spsc;

// ---------------------------------------------------------------------------
// Module: Lock-free SPMC queue (Cycle 2/3, Increment 2)
// ---------------------------------------------------------------------------
pub mod spmc;

// ---------------------------------------------------------------------------
// Module: Lock-free MPSC queue (Cycle 1/2, Increment 3)
// ---------------------------------------------------------------------------
pub mod mpsc;

// Re-export the generated event types at crate root for ergonomic access.
pub use event_generated::event::*;

// Re-export core types at crate root.
pub use sequence::{Sequence, Cursor};
pub use buffer::RingBuffer;
pub use spsc::{Producer, Consumer, Slot, Full, spsc as new_spsc};
pub use barrier::SequenceBarrier;


// =============================================================================
// Unit Tests — Cycle 1: FlatBuffers Serialization & Zero-Copy Verification
// =============================================================================
#[cfg(test)]
mod tests {
    use flatbuffers::FlatBufferBuilder;
    use crate::event_generated::event::{Event, EventArgs};

    /// Test: Basic FlatBuffers serialization roundtrip.
    ///
    /// Verifies that we can:
    /// 1. Serialize an Event using FlatBufferBuilder
    /// 2. Deserialize it via zero-copy `root_as_event`
    /// 3. Read back all fields with correct values
    #[test]
    fn test_event_serialization_roundtrip() {
        // --- Serialize ---
        let mut builder = FlatBufferBuilder::with_capacity(256);

        // String fields must be created before the table they belong to.
        let symbol = builder.create_string("AAPL");

        let event = Event::create(
            &mut builder,
            &EventArgs {
                timestamp_ns: 1_719_273_600_000_000_000, // 2024-06-25T00:00:00Z in nanos
                symbol: Some(symbol),
                price: 195.89,
                volume: 1_500_000,
                sequence_id: 42,
            },
        );

        builder.finish(event, None);
        let buf = builder.finished_data();

        // --- Deserialize (zero-copy) ---
        let event = flatbuffers::root::<Event>(buf)
            .expect("Failed to deserialize Event from FlatBuffer");

        // --- Verify ---
        assert_eq!(event.timestamp_ns(), 1_719_273_600_000_000_000_i64);
        assert_eq!(event.symbol(), Some("AAPL"));
        assert!((event.price() - 195.89).abs() < f64::EPSILON);
        assert_eq!(event.volume(), 1_500_000_u64);
        assert_eq!(event.sequence_id(), 42_u64);
    }

    /// Test: Zero-copy verification — prove no intermediate allocation.
    ///
    /// This test demonstrates the core zero-copy property: the deserialized
    /// `Event` is a thin wrapper over the *same byte slice* that was
    /// serialized. We verify this by:
    /// 1. Checking that `root_as_event` returns a reference into `buf`
    /// 2. Confirming the string field points into the original buffer
    /// 3. Verifying buffer size is reasonable (no bloat from parsing)
    #[test]
    fn test_zero_copy_no_allocation() {
        let mut builder = FlatBufferBuilder::with_capacity(128);
        let symbol = builder.create_string("BTC-USD");

        let event = Event::create(
            &mut builder,
            &EventArgs {
                timestamp_ns: 1_719_360_000_000_000_000,
                symbol: Some(symbol),
                price: 64_250.75,
                volume: 3_200,
                sequence_id: 1,
            },
        );

        builder.finish(event, None);
        let buf = builder.finished_data();

        // The buffer should be compact — FlatBuffers has minimal overhead.
        // An Event with these fields should be well under 128 bytes.
        assert!(
            buf.len() < 128,
            "FlatBuffer is unexpectedly large: {} bytes. \
             Possible alignment issue or unnecessary padding.",
            buf.len()
        );

        // Zero-copy proof: root_as_event returns a reference *into* buf.
        // No new heap allocation occurs here — it's pure pointer arithmetic.
        let event = flatbuffers::root::<Event>(buf)
            .expect("Failed zero-copy deserialization");

        // The string data lives inside the original buffer, not a new String.
        let symbol_str = event.symbol().expect("symbol should be present");
        let symbol_ptr = symbol_str.as_ptr();
        let buf_start = buf.as_ptr();
        let buf_end = unsafe { buf_start.add(buf.len()) };

        assert!(
            symbol_ptr >= buf_start && symbol_ptr < buf_end,
            "String field does not point into the original buffer — \
             zero-copy property violated!"
        );
    }

    /// Test: Multiple events can be serialized independently.
    ///
    /// Simulates a producer writing sequential events, each with a unique
    /// sequence_id. This validates that the generated code correctly handles
    /// repeated serialization with the builder reset pattern.
    #[test]
    fn test_sequential_event_serialization() {
        let symbols = ["AAPL", "GOOGL", "MSFT", "TSLA", "AMZN"];
        let mut builder = FlatBufferBuilder::with_capacity(256);

        for (i, sym) in symbols.iter().enumerate() {
            builder.reset(); // Reuse the builder's internal buffer — zero alloc!

            let symbol = builder.create_string(sym);
            let event = Event::create(
                &mut builder,
                &EventArgs {
                    timestamp_ns: 1_719_273_600_000_000_000 + (i as i64 * 1_000_000),
                    symbol: Some(symbol),
                    price: 100.0 + (i as f64 * 10.5),
                    volume: 1000 * (i as u64 + 1),
                    sequence_id: i as u64,
                },
            );

            builder.finish(event, None);
            let buf = builder.finished_data();

            let deserialized = flatbuffers::root::<Event>(buf)
                .expect("Failed to deserialize sequential event");

            assert_eq!(deserialized.sequence_id(), i as u64);
            assert_eq!(deserialized.symbol(), Some(*sym));
            assert_eq!(deserialized.volume(), 1000 * (i as u64 + 1));
        }
    }

    /// Test: Edge case — empty/default fields.
    ///
    /// FlatBuffers uses default values for missing fields (0 for numerics,
    /// None for strings). This is critical for forward/backward compatibility
    /// when the schema evolves.
    #[test]
    fn test_default_field_values() {
        let mut builder = FlatBufferBuilder::with_capacity(64);

        // Create an event with only defaults (no symbol string).
        let event = Event::create(
            &mut builder,
            &EventArgs {
                timestamp_ns: 0,
                symbol: None,
                price: 0.0,
                volume: 0,
                sequence_id: 0,
            },
        );

        builder.finish(event, None);
        let buf = builder.finished_data();

        let event = flatbuffers::root::<Event>(buf)
            .expect("Failed to deserialize default event");

        assert_eq!(event.timestamp_ns(), 0);
        assert_eq!(event.symbol(), None);
        assert!((event.price() - 0.0).abs() < f64::EPSILON);
        assert_eq!(event.volume(), 0);
        assert_eq!(event.sequence_id(), 0);
    }
}
