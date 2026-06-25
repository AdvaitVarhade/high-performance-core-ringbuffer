// =============================================================================
// Criterion Benchmarks — MPSC Queue Performance
// =============================================================================
// Measures peak throughput of the lock-free MPSC ring buffer.
// Evaluates scaling with 1, 2, and 4 concurrent Producers publishing into 
// a single Consumer to map the contention curve on the CAS claim loop.
// =============================================================================

use core_ringbuffer::event_generated::event::{Event, EventArgs};
use core_ringbuffer::mpsc;
use criterion::{black_box, criterion_group, criterion_main, Criterion, Throughput};
use flatbuffers::FlatBufferBuilder;
use std::thread;

// =============================================================================
// Throughput Benchmarks (Cross-Thread)
// =============================================================================

fn bench_mpsc_throughput_crossthread(c: &mut Criterion) {
    let mut group = c.benchmark_group("mpsc_throughput_crossthread");
    let data = [0u8; 64];

    // Benchmark: 1 Producer, 1 Consumer
    {
        let msg_count = 100_000u64;
        group.throughput(Throughput::Elements(msg_count));
        
        group.bench_function("1p_1c_100k_msgs", |b| {
            b.iter(|| {
                let (mut producers, mut consumer) = mpsc::mpsc(1024, 1);
                let mut producer = producers.pop().unwrap();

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
    }

    // Benchmark: 4 Producers, 1 Consumer
    {
        let msgs_per_producer = 25_000u64;
        let num_producers = 4;
        let total_msgs = msgs_per_producer * (num_producers as u64);
        group.throughput(Throughput::Elements(total_msgs));
        
        group.bench_function("4p_1c_100k_msgs", |b| {
            b.iter(|| {
                let (producers, mut consumer) = mpsc::mpsc(1024, num_producers);

                let mut p_handles = Vec::new();
                for mut producer in producers {
                    let h = thread::spawn(move || {
                        for _ in 0..msgs_per_producer {
                            loop {
                                if producer.try_publish(&data).is_ok() {
                                    break;
                                }
                                std::hint::spin_loop();
                            }
                        }
                    });
                    p_handles.push(h);
                }

                let c_handle = thread::spawn(move || {
                    let mut received = 0;
                    while received < total_msgs {
                        consumer.consume_blocking(|d| {
                            black_box(d);
                        });
                        received += 1;
                    }
                });

                for h in p_handles {
                    h.join().unwrap();
                }
                c_handle.join().unwrap();
            });
        });
    }

    group.finish();
}

// =============================================================================
// FlatBuffers End-to-End
// =============================================================================

fn bench_mpsc_flatbuffers(c: &mut Criterion) {
    let mut group = c.benchmark_group("mpsc_flatbuffers");
    let msgs_per_producer = 25_000u64;
    let num_producers = 4;
    let total_msgs = msgs_per_producer * (num_producers as u64);
    group.throughput(Throughput::Elements(total_msgs));

    group.bench_function("4p_1c_serialize_and_consume", |b| {
        b.iter(|| {
            let (producers, mut consumer) = mpsc::mpsc(1024, num_producers);

            let mut p_handles = Vec::new();
            for mut producer in producers {
                let h = thread::spawn(move || {
                    let mut builder = FlatBufferBuilder::with_capacity(128);
                    for i in 0..msgs_per_producer {
                        builder.reset();
                        let symbol = builder.create_string("MPSC");
                        let event = Event::create(
                            &mut builder,
                            &EventArgs {
                                timestamp_ns: i as i64,
                                symbol: Some(symbol),
                                price: 42.0,
                                volume: 100,
                                sequence_id: i as u64,
                            },
                        );
                        builder.finish(event, None);
                        
                        loop {
                            if producer.try_publish(builder.finished_data()).is_ok() {
                                break;
                            }
                            std::hint::spin_loop();
                        }
                    }
                });
                p_handles.push(h);
            }

            let c_handle = thread::spawn(move || {
                let mut received = 0;
                while received < total_msgs {
                    consumer.consume_blocking(|d| {
                        let ev = flatbuffers::root::<Event>(d).unwrap();
                        black_box(ev.price());
                    });
                    received += 1;
                }
            });

            for h in p_handles {
                h.join().unwrap();
            }
            c_handle.join().unwrap();
        });
    });
    
    group.finish();
}

// =============================================================================
// Adaptive Tuner Benchmarks
// =============================================================================

fn bench_mpsc_adaptive_crossthread(c: &mut Criterion) {
    let mut group = c.benchmark_group("mpsc_adaptive_crossthread");
    let data = [0u8; 64];

    // Benchmark: 4 Producers, 1 Consumer with Adaptive Tuner
    {
        let msgs_per_producer = 25_000u64;
        let num_producers = 4;
        let total_msgs = msgs_per_producer * (num_producers as u64);
        group.throughput(Throughput::Elements(total_msgs));
        
        group.bench_function("4p_1c_100k_msgs_adaptive", |b| {
            b.iter(|| {
                let (producers, mut consumer) = mpsc::mpsc_adaptive(1024, num_producers);

                let mut p_handles = Vec::new();
                for mut producer in producers {
                    let h = thread::spawn(move || {
                        for _ in 0..msgs_per_producer {
                            loop {
                                if producer.try_publish(&data).is_ok() {
                                    break;
                                }
                                std::hint::spin_loop();
                            }
                        }
                    });
                    p_handles.push(h);
                }

                let c_handle = thread::spawn(move || {
                    let mut received = 0;
                    while received < total_msgs {
                        consumer.consume_blocking(|d| {
                            black_box(d);
                        });
                        received += 1;
                    }
                });

                for h in p_handles {
                    h.join().unwrap();
                }
                c_handle.join().unwrap();
            });
        });
    }

    group.finish();
}

criterion_group!(
    benches,
    bench_mpsc_throughput_crossthread,
    bench_mpsc_adaptive_crossthread,
    bench_mpsc_flatbuffers,
);
criterion_main!(benches);
