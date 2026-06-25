// =============================================================================
// Criterion Benchmarks — SPMC Queue Performance
// =============================================================================
// Measures peak throughput and latency of the lock-free SPMC ring buffer.
// Evaluates scaling from 1 Consumer up to 3 Consumers to measure the overhead
// of the Relaxed minimum-sequence scan on the Producer's hot path.
// =============================================================================

use core_ringbuffer::event_generated::event::{Event, EventArgs};
use core_ringbuffer::spmc;
use criterion::{black_box, criterion_group, criterion_main, Criterion, Throughput};
use flatbuffers::FlatBufferBuilder;
use std::thread;

// =============================================================================
// Latency Benchmarks
// =============================================================================

fn bench_spmc_latency(c: &mut Criterion) {
    let mut group = c.benchmark_group("spmc_latency");
    let data_64 = [0u8; 64];

    group.bench_function("1p_1c_64B", |b| {
        let (mut producer, mut consumers) = spmc::spmc(1024, 1);
        b.iter(|| {
            producer.try_publish(black_box(&data_64)).unwrap();
            consumers[0].try_consume(|d| { black_box(d); }).unwrap();
        });
    });

    group.bench_function("1p_3c_64B", |b| {
        let (mut producer, mut consumers) = spmc::spmc(1024, 3);
        b.iter(|| {
            producer.try_publish(black_box(&data_64)).unwrap();
            for c in consumers.iter_mut() {
                c.try_consume(|d| { black_box(d); }).unwrap();
            }
        });
    });

    group.finish();
}

// =============================================================================
// Throughput Benchmarks (Cross-Thread)
// =============================================================================

fn bench_spmc_throughput_crossthread(c: &mut Criterion) {
    let mut group = c.benchmark_group("spmc_throughput_crossthread");
    let data = [0u8; 64];
    let msg_count = 100_000u64;

    group.throughput(Throughput::Elements(msg_count));

    group.bench_function("1p_1c_100k_msgs", |b| {
        b.iter(|| {
            let (mut producer, mut consumers) = spmc::spmc(1024, 1);
            let mut consumer = consumers.pop().unwrap();

            let handle = thread::spawn(move || {
                let mut received = 0;
                while received < msg_count {
                    consumer.consume_blocking(|d| {
                        black_box(d);
                    });
                    received += 1;
                }
            });

            for _ in 0..msg_count {
                loop {
                    if producer.try_publish(&data).is_ok() {
                        break;
                    }
                    std::hint::spin_loop();
                }
            }

            handle.join().unwrap();
        });
    });

    group.bench_function("1p_3c_100k_msgs", |b| {
        b.iter(|| {
            let (mut producer, consumers) = spmc::spmc(1024, 3);

            let mut handles = Vec::new();
            for mut consumer in consumers {
                let h = thread::spawn(move || {
                    let mut received = 0;
                    while received < msg_count {
                        consumer.consume_blocking(|d| {
                            black_box(d);
                        });
                        received += 1;
                    }
                });
                handles.push(h);
            }

            for _ in 0..msg_count {
                loop {
                    if producer.try_publish(&data).is_ok() {
                        break;
                    }
                    std::hint::spin_loop();
                }
            }

            for h in handles {
                h.join().unwrap();
            }
        });
    });

    group.finish();
}

// =============================================================================
// FlatBuffers End-to-End
// =============================================================================

fn bench_spmc_flatbuffers(c: &mut Criterion) {
    let mut group = c.benchmark_group("spmc_flatbuffers");
    
    group.bench_function("1p_3c_serialize_and_consume", |b| {
        let (mut producer, mut consumers) = spmc::spmc(1024, 3);
        let mut builder = FlatBufferBuilder::with_capacity(128);
        
        b.iter(|| {
            builder.reset();
            let symbol = builder.create_string("SPMC");
            let event = Event::create(
                &mut builder,
                &EventArgs {
                    timestamp_ns: 123456789,
                    symbol: Some(symbol),
                    price: 42.0,
                    volume: 100,
                    sequence_id: 1,
                },
            );
            builder.finish(event, None);
            
            producer.try_publish(builder.finished_data()).unwrap();

            for c in consumers.iter_mut() {
                c.try_consume(|d| {
                    let ev = flatbuffers::root::<Event>(d).unwrap();
                    black_box(ev.price());
                }).unwrap();
            }
        });
    });
    
    group.finish();
}

criterion_group!(
    benches,
    bench_spmc_latency,
    bench_spmc_throughput_crossthread,
    bench_spmc_flatbuffers,
);
criterion_main!(benches);
