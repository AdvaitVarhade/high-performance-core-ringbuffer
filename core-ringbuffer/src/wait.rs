use crate::sequence::Sequence;
use std::cell::{Cell, UnsafeCell};
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::{Duration, Instant};

// =============================================================================
// WaitStrategy Trait
// =============================================================================

/// Defines a strategy for waiting on a condition to become true.
/// This abstraction allows swapping out the wait mechanics (spinning vs yielding)
/// to dynamically tune CPU usage against latency.
pub trait WaitStrategy: Send + Sync {
    /// Blocks the current thread until the condition returns `true`.
    fn wait_for<F>(&self, condition: F)
    where
        F: Fn() -> bool;
}

// =============================================================================
// Static Strategies
// =============================================================================

/// A wait strategy that continuously issues CPU spin-loop hints.
/// Yields the lowest possible latency but consumes 100% of a CPU core.
#[derive(Clone, Default)]
pub struct BusySpin;

impl WaitStrategy for BusySpin {
    #[inline]
    fn wait_for<F>(&self, condition: F)
    where
        F: Fn() -> bool,
    {
        while !condition() {
            std::hint::spin_loop();
        }
    }
}

/// A wait strategy that yields the OS thread time slice.
/// Significantly reduces CPU usage but introduces microsecond-level latency jitter.
#[derive(Clone, Default)]
pub struct YieldNow;

impl WaitStrategy for YieldNow {
    #[inline]
    fn wait_for<F>(&self, condition: F)
    where
        F: Fn() -> bool,
    {
        while !condition() {
            std::thread::yield_now();
        }
    }
}

/// A wait strategy that parks the thread for a specified duration.
/// Drastically reduces power consumption at the cost of high latency.
#[derive(Clone)]
pub struct TimedSleep {
    pub duration: Duration,
}

impl WaitStrategy for TimedSleep {
    #[inline]
    fn wait_for<F>(&self, condition: F)
    where
        F: Fn() -> bool,
    {
        while !condition() {
            std::thread::sleep(self.duration);
        }
    }
}

// =============================================================================
// Telemetry & Multi-Armed Bandit Tuner
// =============================================================================

/// Zero-cost telemetry sampler that reads directly from the lock-free sequences.
pub struct QueueTelemetry {
    pub write_seq: Arc<Sequence>,
    pub read_seq: Arc<Sequence>,
}

impl QueueTelemetry {
    /// Returns the current absolute consumer position.
    #[inline]
    pub fn sample_read(&self) -> u64 {
        self.read_seq.load(Ordering::Relaxed)
    }

    /// Returns the current queue depth (lag).
    #[inline]
    pub fn sample_depth(&self) -> u64 {
        let w = self.write_seq.load(Ordering::Relaxed);
        let r = self.read_seq.load(Ordering::Relaxed);
        w.saturating_sub(r)
    }
}

const EPOCH_ITERATIONS: u64 = 1_000;
const NUM_STRATEGIES: usize = 3;

struct TunerState {
    strategy_counts: [u64; NUM_STRATEGIES],
    strategy_rewards: [f64; NUM_STRATEGIES],
    total_epochs: u64,
    current_strategy: usize,
}

/// A dynamic wait strategy that uses the UCB1 Multi-Armed Bandit algorithm 
/// to automatically balance latency and CPU usage in real time.
pub struct AdaptiveTuner {
    telemetry: QueueTelemetry,
    state: UnsafeCell<TunerState>,
    
    // Epoch tracking
    iteration_counter: Cell<u64>,
    last_read_seq: Cell<u64>,
    last_time: Cell<Instant>,
}

unsafe impl Sync for AdaptiveTuner {}
unsafe impl Send for AdaptiveTuner {}

impl AdaptiveTuner {
    pub fn new(telemetry: QueueTelemetry) -> Self {
        Self {
            telemetry,
            state: UnsafeCell::new(TunerState {
                strategy_counts: [0; NUM_STRATEGIES],
                strategy_rewards: [0.0; NUM_STRATEGIES],
                total_epochs: 0,
                current_strategy: 0, // 0 = Spin, 1 = Yield, 2 = Sleep
            }),
            iteration_counter: Cell::new(0),
            last_read_seq: Cell::new(0),
            last_time: Cell::new(Instant::now()),
        }
    }

    /// Evaluates UCB1 math and selects the next strategy.
    fn evaluate_and_switch(&self) {
        let now = Instant::now();
        let last_time = self.last_time.get();
        let elapsed = now.duration_since(last_time).as_secs_f64();
        
        let current_read = self.telemetry.sample_read();
        let last_read = self.last_read_seq.get();
        
        let throughput = if elapsed > 0.0 {
            (current_read.saturating_sub(last_read)) as f64 / elapsed
        } else {
            0.0
        };

        let depth = self.telemetry.sample_depth() as f64;
        let mut reward = throughput;
        
        unsafe {
            let state = &mut *self.state.get();
            
            if throughput == 0.0 {
                match state.current_strategy {
                    0 => reward -= 1000.0,
                    1 => reward -= 100.0,
                    2 => reward -= 10.0,
                    _ => {}
                }
            } else {
                reward -= depth * 10.0;
            }

            state.total_epochs += 1;
            let strat = state.current_strategy;
            state.strategy_counts[strat] += 1;
            
            let n = state.strategy_counts[strat] as f64;
            let q = state.strategy_rewards[strat];
            state.strategy_rewards[strat] = q + (reward - q) / n;

            let mut best_ucb = f64::NEG_INFINITY;
            let mut best_strat = 0;
            
            let c = 100.0; 
            let ln_t = (state.total_epochs as f64).ln();

            for i in 0..NUM_STRATEGIES {
                if state.strategy_counts[i] == 0 {
                    best_strat = i;
                    break;
                }
                
                let q_i = state.strategy_rewards[i];
                let n_i = state.strategy_counts[i] as f64;
                let ucb = q_i + c * (ln_t / n_i).sqrt();
                
                if ucb > best_ucb {
                    best_ucb = ucb;
                    best_strat = i;
                }
            }

            if depth > 50.0 {
                best_strat = 0;
            }

            state.current_strategy = best_strat;
        }

        self.last_read_seq.set(current_read);
        self.last_time.set(now);
    }
}

impl WaitStrategy for AdaptiveTuner {
    #[inline]
    fn wait_for<F>(&self, condition: F)
    where
        F: Fn() -> bool,
    {
        while !condition() {
            let iters = self.iteration_counter.get() + 1;
            if iters >= EPOCH_ITERATIONS {
                self.evaluate_and_switch();
                self.iteration_counter.set(0);
            } else {
                self.iteration_counter.set(iters);
            }

            let current_strat = unsafe { (*self.state.get()).current_strategy };
            match current_strat {
                0 => std::hint::spin_loop(),
                1 => std::thread::yield_now(),
                _ => std::thread::sleep(Duration::from_micros(1)),
            }
        }
        
        self.iteration_counter.set(0);
    }
}
