// =============================================================================
// Criterion Benchmarks — SPSC Queue Performance
// =============================================================================
// Measures peak throughput and latency of the lock-free SPSC ring buffer.
//
// Benchmark categories:
// 1. Latency: Time for a single publish → consume cycle (nanoseconds)
// 2. Throughput: Messages per second (same-thread and cross-thread)
// 3. FlatBuffers: End-to-end serialize → publish → consume → deserialize
// 4. Percentile Distribution: p50/p99/p99.9 latency computation
// =============================================================================

use core_ringbuffer::event_generated::event::{Event, EventArgs};
use core_ringbuffer::spsc;
use criterion::{black_box, criterion_group, criterion_main, Criterion, Throughput};
use flatbuffers::FlatBufferBuilder;
use std::time::{Duration, Instant};

// =============================================================================
// Latency Benchmarks
// =============================================================================

/// Measures the per-operation latency of a single publish → consume cycle.
///
/// This is the purest measure of the data structure overhead: how many
/// nanoseconds does it take to write bytes into a slot (Release) and read
/// them back (Acquire) on the same thread?
///
/// Expected: sub-100ns on modern x86-64 (dominated by the two atomic
/// store/load operations and the memcpy into the slot).
fn bench_single_op_latency(c: &mut Criterion) {
    let mut group = c.benchmark_group("latency");
    let data_64 = [0u8; 64];
    let data_128 = [0u8; 128];

    // 64-byte payload (typical small event)
    group.bench_function("publish_consume_64B", |b| {
        let (mut producer, mut consumer) = spsc::spsc(1024);
        b.iter(|| {
            producer.try_publish(black_box(&data_64)).unwrap();
            consumer.try_consume(|d| { black_box(d); }).unwrap();
        });
    });

    // 128-byte payload (typical FlatBuffer event)
    group.bench_function("publish_consume_128B", |b| {
        let (mut producer, mut consumer) = spsc::spsc(1024);
        b.iter(|| {
            producer.try_publish(black_box(&data_128)).unwrap();
            consumer.try_consume(|d| { black_box(d); }).unwrap();
        });
    });

    group.finish();
}

// =============================================================================
// Throughput Benchmarks
// =============================================================================

/// Measures same-thread throughput: how many publish+consume operations
/// per second when producer and consumer alternate on the same thread.
///
/// This eliminates cross-core communication overhead and measures the
/// raw data structure throughput ceiling.
fn bench_same_thread_throughput(c: &mut Criterion) {
    let mut group = c.benchmark_group("throughput_same_thread");
    let batch = 10_000u64;
    group.throughput(Throughput::Elements(batch));

    let data = [0u8; 64];

    group.bench_function("10k_msgs_64B", |b| {
        let (mut producer, mut consumer) = spsc::spsc(8192);
        b.iter(|| {
            for _ in 0..batch {
                producer.try_publish(black_box(&data)).unwrap();
                consumer.try_consume(|d| {
                    black_box(d);
                }).unwrap();
            }
        });
    });

    group.finish();
}

/// Measures cross-thread throughput: producer and consumer on separate
/// OS threads, communicating through the lock-free ring buffer.
///
/// This is the real-world performance metric. It includes:
/// - L1/L2 cache misses from cross-core cache line transfers
/// - Memory barrier costs of Acquire/Release on x86-64
/// - Busy-spin overhead when buffer is full/empty
fn bench_cross_thread_throughput(c: &mut Criterion) {
    let mut group = c.benchmark_group("throughput_cross_thread");
    let n = 100_000u64;
    group.throughput(Throughput::Elements(n));
    group.sample_size(20); // Fewer samples due to thread spawn overhead

    group.bench_function("100k_msgs_64B", |b| {
        let data = [0u8; 64];
        b.iter_custom(|iters| {
            let mut total = Duration::ZERO;
            for _ in 0..iters {
                let (mut producer, mut consumer) = spsc::spsc(8192);

                let start = Instant::now();

                let p = std::thread::spawn(move || {
                    for _ in 0..n {
                        while producer.try_publish(black_box(&data)).is_err() {
                            std::hint::spin_loop();
                        }
                    }
                });

                let c = std::thread::spawn(move || {
                    let mut count = 0u64;
                    while count < n {
                        if consumer.try_consume(|d| { black_box(d); }).is_some() {
                            count += 1;
                        } else {
                            std::hint::spin_loop();
                        }
                    }
                });

                p.join().unwrap();
                c.join().unwrap();
                total += start.elapsed();
            }
            total
        });
    });

    group.finish();
}

// =============================================================================
// FlatBuffers Integration Benchmark
// =============================================================================

/// End-to-end FlatBuffers benchmark: serialize → publish → consume → deserialize.
///
/// This measures the complete data path including:
/// - FlatBufferBuilder serialization (producer side)
/// - Memcpy into the ring buffer slot
/// - Acquire/Release atomic operations
/// - Zero-copy FlatBuffers deserialization (consumer side)
/// - Field access on the deserialized Event
fn bench_flatbuffer_roundtrip(c: &mut Criterion) {
    let mut group = c.benchmark_group("flatbuffer_roundtrip");

    group.bench_function("serialize_publish_consume_deserialize", |b| {
        let (mut producer, mut consumer) = spsc::spsc(1024);
        let mut builder = FlatBufferBuilder::with_capacity(128);

        b.iter(|| {
            // Serialize
            builder.reset();
            let symbol = builder.create_string("AAPL");
            let event = Event::create(
                &mut builder,
                &EventArgs {
                    timestamp_ns: black_box(1_719_273_600_000_000_000),
                    symbol: Some(symbol),
                    price: black_box(195.89),
                    volume: black_box(1_500_000),
                    sequence_id: black_box(42),
                },
            );
            builder.finish(event, None);

            // Publish
            producer.try_publish(builder.finished_data()).unwrap();

            // Consume + zero-copy deserialize
            consumer
                .try_consume(|slot_data| {
                    let event = flatbuffers::root::<Event>(slot_data).unwrap();
                    // Touch all fields to prevent dead-code elimination
                    black_box(event.timestamp_ns());
                    black_box(event.symbol());
                    black_box(event.price());
                    black_box(event.volume());
                    black_box(event.sequence_id());
                })
                .unwrap();
        });
    });

    group.finish();
}

// =============================================================================
// P99 Latency Distribution
// =============================================================================

/// Computes explicit p50/p99/p99.9 latency percentiles.
///
/// Criterion reports mean/median/stddev, but for latency-sensitive systems
/// the tail latencies (p99, p99.9) are the critical metric. This benchmark
/// collects per-operation timings and computes exact percentiles.
fn bench_p99_latency(c: &mut Criterion) {
    c.bench_function("p99_latency_distribution", |b| {
        let data = [0u8; 64];
        b.iter_custom(|iters| {
            let iters = iters.max(100); // Minimum 100 samples for meaningful percentiles
            let (mut producer, mut consumer) = spsc::spsc(1024);
            let mut latencies = Vec::with_capacity(iters as usize);

            for _ in 0..iters {
                let start = Instant::now();
                producer.try_publish(black_box(&data)).unwrap();
                consumer.try_consume(|d| { black_box(d); }).unwrap();
                latencies.push(start.elapsed());
            }

            latencies.sort();
            let len = latencies.len();

            if len >= 100 {
                let p50 = latencies[len * 50 / 100];
                let p99 = latencies[len * 99 / 100];
                let p999 = latencies[len.saturating_mul(999) / 1000];
                let min = latencies[0];
                let max = latencies[len - 1];

                eprintln!(
                    "\n  SPSC Latency Percentiles ({len} samples):\n    \
                     min:   {:>8.1?}\n    \
                     p50:   {:>8.1?}\n    \
                     p99:   {:>8.1?}\n    \
                     p99.9: {:>8.1?}\n    \
                     max:   {:>8.1?}",
                    min, p50, p99, p999, max
                );
            }

            latencies.iter().sum()
        });
    });
}

// =============================================================================
// Criterion Entry Point
// =============================================================================

criterion_group!(
    benches,
    bench_single_op_latency,
    bench_same_thread_throughput,
    bench_cross_thread_throughput,
    bench_flatbuffer_roundtrip,
    bench_p99_latency,
);
criterion_main!(benches);
