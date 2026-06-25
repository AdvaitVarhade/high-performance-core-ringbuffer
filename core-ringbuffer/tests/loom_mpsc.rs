// =============================================================================
// Loom Model-Checking Tests — MPSC Two-Stage Commit Protocol
// =============================================================================

#[cfg(loom)]
mod tests {
    use loom::sync::atomic::{AtomicUsize, Ordering};
    use loom::sync::Arc;
    use loom::thread;
    use loom::cell::UnsafeCell;

    struct MPSCSlotProtocol {
        data: UnsafeCell<usize>,
        published_seq: AtomicUsize,
    }

    struct MPSCQueueProtocol {
        slots: Vec<MPSCSlotProtocol>,
        claim_seq: AtomicUsize,
        capacity: usize,
    }

    #[test]
    fn test_mpsc_protocol_2p_1c() {
        loom::model(|| {
            let capacity = 2; // Two slots

            let mut slots = Vec::new();
            for _ in 0..capacity {
                slots.push(MPSCSlotProtocol {
                    data: UnsafeCell::new(0),
                    published_seq: AtomicUsize::new(usize::MAX),
                });
            }

            let protocol = Arc::new(MPSCQueueProtocol {
                slots,
                claim_seq: AtomicUsize::new(0),
                capacity,
            });

            // Producers
            let mut p_handles = Vec::new();
            for p_id in 0..2 {
                let p = Arc::clone(&protocol);
                p_handles.push(thread::spawn(move || {
                    // Claim a sequence number
                    // Since capacity is 2 and there are 2 producers, they can never wrap,
                    // so we don't need to model back-pressure here.
                    let seq = p.claim_seq.fetch_add(1, Ordering::Relaxed);
                    
                    let slot_idx = seq % p.capacity;
                    let slot = &p.slots[slot_idx];

                    // Write data safely since we uniquely claimed `seq`
                    unsafe {
                        slot.data.with_mut(|v| *v = p_id + 1); // 1 or 2
                    }

                    // Publish the slot
                    slot.published_seq.store(seq, Ordering::Release);
                }));
            }

            // Consumer
            let p = Arc::clone(&protocol);
            let c_handle = thread::spawn(move || {
                let mut next_read = 0;
                let mut sum = 0;

                while next_read < 2 {
                    let slot_idx = next_read % p.capacity;
                    let slot = &p.slots[slot_idx];

                    // Block until the specific slot is published with our expected sequence
                    loop {
                        let published = slot.published_seq.load(Ordering::Acquire);
                        if published == next_read {
                            break;
                        }
                        loom::thread::yield_now();
                    }

                    // Read data safely
                    unsafe {
                        let val = slot.data.with(|v| *v);
                        sum += val;
                        assert!(val == 1 || val == 2);
                    }

                    next_read += 1;
                }

                assert_eq!(sum, 3); // 1 + 2
            });

            for h in p_handles {
                h.join().unwrap();
            }
            c_handle.join().unwrap();
        });
    }
}
