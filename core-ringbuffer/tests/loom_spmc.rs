// =============================================================================
// Loom Model-Checking Tests — SPMC Acquire/Release Protocol
// =============================================================================
// Tests the SPMC synchronization protocol:
// - Producer Relaxed scan + single Acquire load on slowest consumer
// - Consumer Acquire load on write sequence
// - Producer Release store on write sequence
// - Consumer Release store on read sequence
// =============================================================================

#[cfg(loom)]
mod tests {
    use loom::sync::atomic::{AtomicUsize, Ordering};
    use loom::sync::Arc;
    use loom::thread;
    use loom::cell::UnsafeCell;

    struct SPMCProtocol {
        // Mock ring buffer slot
        data: UnsafeCell<usize>,
        write_seq: AtomicUsize,
        consumer_seqs: Vec<Arc<AtomicUsize>>,
        capacity: usize,
    }

    #[test]
    fn test_spmc_protocol_1p_2c() {
        loom::model(|| {
            let num_consumers = 2;
            let capacity = 1;

            let mut c_seqs = Vec::new();
            for _ in 0..num_consumers {
                c_seqs.push(Arc::new(AtomicUsize::new(0)));
            }

            let protocol = Arc::new(SPMCProtocol {
                data: UnsafeCell::new(0),
                write_seq: AtomicUsize::new(0),
                consumer_seqs: c_seqs.clone(),
                capacity,
            });

            // Consumers
            let mut c_handles = Vec::new();
            for c_seq in c_seqs {
                let p = Arc::clone(&protocol);
                let c_seq = Arc::clone(&c_seq);
                
                c_handles.push(thread::spawn(move || {
                    // Consumer blocks until write_seq >= 1
                    let mut available;
                    loop {
                        available = p.write_seq.load(Ordering::Acquire);
                        if available >= 1 {
                            break;
                        }
                        loom::thread::yield_now();
                    }

                    // Read data safely
                    unsafe {
                        let val = p.data.with(|v| *v);
                        assert_eq!(val, 42); // Producer writes 42
                    }

                    // Consumer advances its read_seq
                    c_seq.store(1, Ordering::Release);
                }));
            }

            // Producer
            let p = Arc::clone(&protocol);
            let p_handle = thread::spawn(move || {
                // Publish first message
                unsafe { p.data.with_mut(|v| *v = 42); }
                p.write_seq.store(1, Ordering::Release);

                // Publish second message (needs to block until consumers read)
                let mut min_seq;
                loop {
                    min_seq = usize::MAX;
                    
                    for seq in p.consumer_seqs.iter() {
                        let val = seq.load(Ordering::Relaxed);
                        if val < min_seq {
                            min_seq = val;
                        }
                    }

                    loom::sync::atomic::fence(Ordering::Acquire);

                    // Since capacity is 1, we can write msg 2 when min_seq >= 1
                    if min_seq >= 1 {
                        break;
                    }
                    loom::thread::yield_now();
                }

                // Producer overwrites data
                unsafe { p.data.with_mut(|v| *v = 99); }
                p.write_seq.store(2, Ordering::Release);
            });

            p_handle.join().unwrap();
            for h in c_handles {
                h.join().unwrap();
            }
        });
    }
}
