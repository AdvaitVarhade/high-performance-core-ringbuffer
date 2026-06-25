use core_ringbuffer::event_generated::event::{Event, EventArgs};
use core_ringbuffer::mpsc::mpsc;
use flatbuffers::FlatBufferBuilder;
use std::thread;

const MESSAGES_PER_PRODUCER: u64 = 500_000;
const NUM_PRODUCERS: usize = 4;
const TOTAL_MESSAGES: u64 = MESSAGES_PER_PRODUCER * (NUM_PRODUCERS as u64);
const RING_BUFFER_CAPACITY: usize = 1024;

#[test]
fn test_mpsc_threaded_4p_1c_flatbuffers() {
    let (producers, mut consumer) = mpsc(RING_BUFFER_CAPACITY, NUM_PRODUCERS);

    // Spawn 4 producer threads
    let mut producer_handles = Vec::new();
    for (producer_id, mut producer) in producers.into_iter().enumerate() {
        let handle = thread::spawn(move || {
            // Unique FlatBufferBuilder per thread (Cycle 3)
            let mut builder = FlatBufferBuilder::with_capacity(128);

            for i in 0..MESSAGES_PER_PRODUCER {
                builder.reset();
                let symbol = builder.create_string(&format!("MPSC-{}", producer_id));
                let event = Event::create(
                    &mut builder,
                    &EventArgs {
                        timestamp_ns: i as i64,
                        symbol: Some(symbol),
                        price: 100.0 + (i as f64 * 0.1),
                        volume: i * 10,
                        sequence_id: i,
                    },
                );
                builder.finish(event, None);
                let data = builder.finished_data();

                // Strict back-pressure: block if buffer is full
                loop {
                    match producer.try_publish(data) {
                        Ok(_) => break,
                        Err(_) => {
                            std::hint::spin_loop();
                        }
                    }
                }
            }
        });
        producer_handles.push(handle);
    }

    // Spawn 1 consumer thread
    let consumer_handle = thread::spawn(move || {
        let mut expected_sequence = 0u64;
        let mut received_counts = vec![0u64; NUM_PRODUCERS];

        while expected_sequence < TOTAL_MESSAGES {
            consumer.consume_blocking(|bytes| {
                let event = flatbuffers::root::<Event>(bytes)
                    .expect("Failed to deserialize Event from ring buffer slot");

                let symbol = event.symbol().unwrap();
                let producer_id: usize = symbol.split('-').nth(1).unwrap().parse().unwrap();
                
                // Track how many messages we've seen from this producer
                let p_seq = received_counts[producer_id];
                assert_eq!(
                    event.sequence_id(),
                    p_seq,
                    "Consumer expected sequence {} from producer {}, but got {}",
                    p_seq,
                    producer_id,
                    event.sequence_id()
                );
                
                received_counts[producer_id] += 1;
                expected_sequence += 1;
            });
        }

        assert_eq!(expected_sequence, TOTAL_MESSAGES);
        for &count in &received_counts {
            assert_eq!(count, MESSAGES_PER_PRODUCER);
        }
    });

    // Wait for all threads to complete
    for handle in producer_handles {
        handle.join().unwrap();
    }
    consumer_handle.join().unwrap();
}
