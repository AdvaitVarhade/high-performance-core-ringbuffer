use core_ringbuffer::event_generated::event::{Event, EventArgs};
use core_ringbuffer::{spmc::spmc, Full};
use flatbuffers::FlatBufferBuilder;
use std::thread;

const NUM_MESSAGES: u64 = 1_000_000;
const RING_BUFFER_CAPACITY: usize = 1024;
const NUM_CONSUMERS: usize = 3;

#[test]
fn test_spmc_threaded_1p_3c_flatbuffers() {
    let (mut producer, consumers) = spmc(RING_BUFFER_CAPACITY, NUM_CONSUMERS);

    // Spawn 3 consumer threads
    let mut consumer_handles = Vec::new();
    for (consumer_id, mut consumer) in consumers.into_iter().enumerate() {
        let handle = thread::spawn(move || {
            let mut expected_sequence = 0u64;

            while expected_sequence < NUM_MESSAGES {
                // Use blocking consume for low latency
                consumer.consume_blocking(|bytes| {
                    let event = flatbuffers::root::<Event>(bytes)
                        .expect("Failed to deserialize Event from ring buffer slot");

                    // Verify ordering and data integrity
                    assert_eq!(
                        event.sequence_id(),
                        expected_sequence,
                        "Consumer {} expected sequence {}, but got {}",
                        consumer_id,
                        expected_sequence,
                        event.sequence_id()
                    );

                    assert_eq!(
                        event.volume(),
                        expected_sequence * 10,
                        "Consumer {} got wrong volume",
                        consumer_id
                    );

                    expected_sequence += 1;
                });
            }

            assert_eq!(expected_sequence, NUM_MESSAGES);
        });
        consumer_handles.push(handle);
    }

    // Spawn 1 producer thread
    let producer_handle = thread::spawn(move || {
        let mut builder = FlatBufferBuilder::with_capacity(128);

        for i in 0..NUM_MESSAGES {
            builder.reset();
            let symbol = builder.create_string("SPMC");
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

    // Wait for all threads to complete
    producer_handle.join().unwrap();
    for handle in consumer_handles {
        handle.join().unwrap();
    }
}
