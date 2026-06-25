// =============================================================================
// Multi-Threaded Integration Tests — SPSC Queue
// =============================================================================
// These tests prove the SPSC queue works correctly under real concurrency.
// Producer and consumer run on separate OS threads, communicating exclusively
// through the lock-free ring buffer with Acquire/Release memory ordering.
// =============================================================================

use core_ringbuffer::spsc;
use core_ringbuffer::event_generated::event::{Event, EventArgs};
use flatbuffers::FlatBufferBuilder;
use std::thread;

/// 1,000,000 sequential messages across two threads.
///
/// This is the primary concurrency correctness test. It verifies:
/// 1. Every message arrives exactly once (no duplication, no loss)
/// 2. Messages arrive in strict FIFO order (no reordering)
/// 3. Data integrity is preserved across the thread boundary
/// 4. The Acquire/Release ordering correctly synchronizes the handoff
///
/// The producer writes sequence numbers 0..1,000,000 as u64 bytes.
/// The consumer verifies each matches the expected monotonic sequence.
/// Any Acquire/Release violation would manifest as either:
/// - A stale read (wrong value)
/// - A torn read (corrupted bytes)
/// - A missed update (consumer sees old sequence)
#[test]
fn test_spsc_1m_sequential_messages_across_threads() {
    const NUM_MESSAGES: u64 = 1_000_000;
    let (mut producer, mut consumer) = spsc::spsc(8192);

    // --- Producer thread ---
    let producer_handle = thread::spawn(move || {
        for i in 0..NUM_MESSAGES {
            let bytes = i.to_le_bytes();
            // Busy-spin on full buffer (SPSC back-pressure).
            while producer.try_publish(&bytes).is_err() {
                std::hint::spin_loop();
            }
        }
    });

    // --- Consumer thread ---
    let consumer_handle = thread::spawn(move || {
        let mut expected: u64 = 0;
        while expected < NUM_MESSAGES {
            if let Some(()) = consumer.try_consume(|data| {
                let val = u64::from_le_bytes(
                    data.try_into()
                        .expect("payload should be 8 bytes"),
                );
                assert_eq!(
                    val, expected,
                    "Ordering violation! Expected sequence {expected}, got {val}. \
                     This indicates a memory ordering bug in the SPSC queue."
                );
            }) {
                expected += 1;
            } else {
                std::hint::spin_loop();
            }
        }
        expected
    });

    producer_handle.join().expect("producer thread panicked");
    let total = consumer_handle.join().expect("consumer thread panicked");

    assert_eq!(
        total, NUM_MESSAGES,
        "Consumer did not receive all messages"
    );
}

/// 100,000 FlatBuffer Event payloads across two threads.
///
/// This is the end-to-end integration test for the complete data path:
/// 1. Producer serializes FlatBuffer Events on its thread
/// 2. Serialized bytes are published into the ring buffer
/// 3. Consumer deserializes with zero-copy on its thread
/// 4. All field values are verified
///
/// This proves that FlatBuffers' zero-copy deserialization works correctly
/// when the serialized bytes are written by one thread and read by another,
/// with only Acquire/Release ordering (no SeqCst) mediating access.
#[test]
fn test_spsc_100k_flatbuffer_events_across_threads() {
    const NUM_EVENTS: u64 = 100_000;
    let (mut producer, mut consumer) = spsc::spsc(4096);

    // --- Producer thread: serialize and publish FlatBuffer events ---
    let producer_handle = thread::spawn(move || {
        let mut builder = FlatBufferBuilder::with_capacity(128);

        for i in 0..NUM_EVENTS {
            builder.reset();
            let symbol = builder.create_string("AAPL");
            let event = Event::create(
                &mut builder,
                &EventArgs {
                    timestamp_ns: i as i64 * 1_000_000,
                    symbol: Some(symbol),
                    price: 100.0 + (i as f64 * 0.01),
                    volume: i,
                    sequence_id: i,
                },
            );
            builder.finish(event, None);

            while producer.try_publish(builder.finished_data()).is_err() {
                std::hint::spin_loop();
            }
        }
    });

    // --- Consumer thread: zero-copy deserialize and verify ---
    let consumer_handle = thread::spawn(move || {
        let mut count: u64 = 0;
        while count < NUM_EVENTS {
            if let Some(()) = consumer.try_consume(|slot_data| {
                let event = flatbuffers::root::<Event>(slot_data)
                    .expect("FlatBuffer deserialization failed on consumer thread");

                assert_eq!(
                    event.sequence_id(),
                    count,
                    "FlatBuffer event ordering violation at sequence {count}"
                );
                assert_eq!(event.symbol(), Some("AAPL"));
                assert_eq!(event.volume(), count);
                assert!(
                    (event.price() - (100.0 + count as f64 * 0.01)).abs() < 1e-9,
                    "Price mismatch at sequence {count}"
                );
            }) {
                count += 1;
            } else {
                std::hint::spin_loop();
            }
        }
        count
    });

    producer_handle.join().expect("producer thread panicked");
    let total = consumer_handle.join().expect("consumer thread panicked");

    assert_eq!(total, NUM_EVENTS);
}

/// Stress test with minimum capacity (1 slot).
///
/// Forces maximum contention: the producer and consumer fight over a single
/// slot. Every publish requires the consumer to have consumed the previous
/// message first. This is the worst-case scenario for the cached read_seq
/// optimization — the cache is invalidated on every operation.
#[test]
fn test_spsc_minimum_capacity_cross_thread() {
    const NUM_MESSAGES: u64 = 100_000;
    let (mut producer, mut consumer) = spsc::spsc(1);

    let producer_handle = thread::spawn(move || {
        for i in 0..NUM_MESSAGES {
            let bytes = i.to_le_bytes();
            while producer.try_publish(&bytes).is_err() {
                std::hint::spin_loop();
            }
        }
    });

    let consumer_handle = thread::spawn(move || {
        let mut expected: u64 = 0;
        while expected < NUM_MESSAGES {
            if let Some(()) = consumer.try_consume(|data| {
                let val = u64::from_le_bytes(data.try_into().unwrap());
                assert_eq!(val, expected);
            }) {
                expected += 1;
            } else {
                std::hint::spin_loop();
            }
        }
    });

    producer_handle.join().unwrap();
    consumer_handle.join().unwrap();
}

/// Burst pattern test: producer writes bursts, consumer drains bursts.
///
/// Models a realistic workload where events arrive in bursts (e.g., market
/// data during high-activity periods) rather than at a constant rate.
/// The buffer fills and drains repeatedly, exercising the back-pressure
/// mechanism and wrap-around logic under concurrent access.
#[test]
fn test_spsc_burst_pattern_across_threads() {
    const BURST_SIZE: u64 = 512;
    const NUM_BURSTS: u64 = 100;
    const TOTAL: u64 = BURST_SIZE * NUM_BURSTS;
    let (mut producer, mut consumer) = spsc::spsc(1024);

    let producer_handle = thread::spawn(move || {
        for i in 0..TOTAL {
            let bytes = i.to_le_bytes();
            while producer.try_publish(&bytes).is_err() {
                std::hint::spin_loop();
            }
            // Simulate bursty arrival: tiny pause between bursts
            if (i + 1) % BURST_SIZE == 0 {
                thread::yield_now();
            }
        }
    });

    let consumer_handle = thread::spawn(move || {
        let mut expected: u64 = 0;
        while expected < TOTAL {
            if let Some(()) = consumer.try_consume(|data| {
                let val = u64::from_le_bytes(data.try_into().unwrap());
                assert_eq!(val, expected);
            }) {
                expected += 1;
            } else {
                std::hint::spin_loop();
            }
        }
    });

    producer_handle.join().unwrap();
    consumer_handle.join().unwrap();
}
