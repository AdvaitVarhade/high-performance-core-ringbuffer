# High-Performance Ring Buffer with FlatBuffers Integration
**Process Model:** Strict Incremental
**Current Increment:** Increment 4 (Dynamic Adaptive Wait Strategy via UCB1)
**Status:** Complete

## 🎯 Increment 2 Objective
Extend the core architecture to support a Single-Producer/Multi-Consumer (SPMC) topology. Multiple downstream consumers must be able to read the same stream of FlatBuffers events concurrently at independent speeds, synchronized via lock-free sequence barriers without data races or memory corruption.

---

## 🔄 Execution Cycles

### [x] Cycle 1: Sequence Barrier & Dependency Graph Architecture
**Goal:** Implement the tracking mechanism that allows consumers to depend on the producer or other consumers.
* **Tasks:**
    * [x] Design a `SequenceBarrier` struct that holds an atomic reference to a collection of gating sequences.
    * [x] Implement a `wait_for(sequence)` method on the barrier utilizing `Ordering::Acquire` memory semantics.
    * [x] Write unit tests verifying that a barrier correctly blocks progress if a dependent sequence lags behind.

### [x] Cycle 2: SPMC Ring Buffer Refactoring & Implementation
**Goal:** Rewrite the `Producer` to coordinate with multiple downstream consumer sequences.
* **Tasks:**
    * [x] Modify the `Producer` to track an array/slice of consumer cursors instead of a single `read_idx`.
    * [x] Implement the "slowest consumer check" using a relaxed-load cache optimization to minimize bus traffic.
    * [x] Expose an API that allows registering independent consumers dynamically or at initialization.

### [x] Cycle 3: Zero-Copy Multi-Consumer Integration
**Goal:** Verify that multiple threads can concurrently call zero-copy FlatBuffers reads on the same underlying memory slot safely.
* **Tasks:**
    * [x] Implement the SPMC `Consumer` loop using the callback-based `try_consume` pattern.
    * [x] Ensure Rust’s ownership model holds: the underlying bytes in the ring buffer slot must remain immutable while any consumer holds a FlatBuffers reference.

### [x] Cycle 4: Thread Sanity, Loom, and Performance Differential
**Goal:** Prove thread safety under multi-consumer contention and measure the performance delta.
* **Tasks:**
    * [ ] Run `cargo +nightly test -Z sanitizer=thread` to ensure no data races exist between concurrent reads.
    * [ ] Run `loom` to verify the `SequenceBarrier` logic across overlapping thread steps.
    * [ ] Run `criterion` benchmarks to compare SPMC throughput against our baseline 27.5M msg/s SPSC metric.

---

## 🚀 Future Increments
* **Increment 3:** MPSC (Multi-Producer/Single-Consumer) with atomic CAS retry loops.
* **Increment 4:** Dynamic Wait Strategy (Busy-Spin, Yield, Sleep).

---

## 🎯 Increment 3 Objective
Extend the architecture to support a Multi-Producer/Single-Consumer (MPSC) topology. Multiple upstream producer threads must be able to concurrently serialize and publish FlatBuffers events into the ring buffer without mutual exclusion locks, while a single consumer reads the unified stream deterministically.

---

## 🔄 Execution Cycles

### `[x]` Cycle 1: Multi-Producer Claim & Reservation Mechanics
**Goal:** Implement a thread-safe slot reservation system for concurrent producers.
* **Tasks:**
    * `[x]` Introduce a `claim_seq` atomic counter tracking slots currently being written to.
    * `[x]` Implement an atomic `compare_exchange` (CAS) loop for producers to safely claim a unique write sequence under heavy contention.
    * `[x]` Maintain strict back-pressure checking against the single Consumer's cursor using the `Relaxed` + `Acquire` fence optimization verified in Increment 2.

### `[x]` Cycle 2: Slot Availability & Two-Stage Commit
**Goal:** Prevent the consumer from reading a slot that has been claimed but not yet fully written by a lagging producer thread.
* **Tasks:**
    * `[x]` Implement a mechanism to track publication states per slot. (Options: An array of atomic booleans/sequences matching ring buffer slots, or an interleaved header).
    * `[x]` Modify the `Producer::publish` method to write FlatBuffers data into the reserved slot, followed by a `Release` store to that slot's specific availability flag.
    * `[x]` Modify the `Consumer` to gate its reads not just on the global sequence, but on the individual slot availability flag.

### `[x]` Cycle 3: MPSC API Refactoring & Interface Alignment
**Goal:** Align the factory method to output multiple `Producer` handles while preserving zero-copy.
* **Tasks:**
    * `[x]` Expose the factory pattern: `pub fn mpsc(capacity: usize, num_producers: usize) -> (Vec<Producer>, Consumer)` or allow cloning the `Producer` handle.
    * `[x]` Ensure the FlatBuffers initialization handles thread-local or unique builders per producer thread to eliminate cross-thread allocation bottlenecks.

### `[x]` Cycle 4: Contention Stress Testing, Loom, and Benchmarks
**Goal:** Prove memory visibility under heavy write contention and check performance degradation.
* **Tasks:**
    * `[x]` Write an integration test with 4 Producer threads hammering 1 Consumer thread with 2,000,000 total FlatBuffers events.
    * `[x]` Run `loom` to exhaustively check for race conditions where a lagging producer's write is bypassed by a faster producer.
    * `[x]` Run `criterion` benchmarks to map the throughput curve as the number of competing producer threads scales.

---

## 🎯 Increment 4 Objective
Replace static busy-spinning with an adaptive, lock-free wait strategy engine. The system must dynamically balance ultra-low latency against CPU core starvation by utilizing a Multi-Armed Bandit (UCB1) algorithm to select the optimal backoff strategy (Spin, Yield, Sleep) in real time based on continuous execution telemetry.

---

## 🔄 Execution Cycles

### `[x]` Cycle 1: Wait Strategy Abstraction & Telemetry Engine
**Goal:** Abstract the wait mechanics and implement zero-cost telemetry hooks.
* **Tasks:**
    * `[x]` Create a `WaitStrategy` trait with methods like `wait_for<F>(&self, condition: F)` where `F: Fn() -> bool`.
    * `[x]` Implement three discrete concrete strategies: `BusySpin`, `YieldNow`, and `TimedSleep`.
    * `[x]` Implement a lightweight `QueueTelemetry` tracker that samples `throughput`, `queue_depth`, and `consumer_lag` using `Relaxed` counters without introducing branch penalties on the hot path.

### `[x]` Cycle 2: Multi-Armed Bandit (UCB1) Online Tuner
**Goal:** Implement the mathematical optimization loop to select strategies dynamically.
* **Tasks:**
    * `[x]` Create the `AdaptiveTuner` struct implementing the UCB1 or Thompson Sampling algorithm.
    * `[x]` Design the reward function: $Reward = \alpha \cdot Throughput - \beta \cdot CPU\_Utilization$. The tuner must seek to maximize throughput while minimizing unnecessary core burning.
    * `[x]` Ensure the optimization calculation runs on a cool epoch interval (e.g., once every 10,000 evaluations) to prevent the tuner itself from causing latency jitter.

### `[x]` Cycle 3: Integration into SPSC, SPMC, and MPSC Topologies
**Goal:** Swap out the hardcoded spin loops across all existing queue models with the new `AdaptiveTuner`.
* **Tasks:**
    * `[x]` Refactor SPSC, SPMC, and MPSC components to accept the adaptive wait strategy framework.
    * `[x]` Ensure that under burst-traffic patterns, the tuner immediately snaps back to `BusySpin`, and under prolonged idle states, it safely degrades to `TimedSleep`.

### `[x]` Cycle 4: Profiling, Power Analysis, and Final Performance Review
**Goal:** Verify CPU mitigation and ensure peak throughput is preserved.
* **Tasks:**
    * `[x]` Run `perf stat` and `perf record` on Linux to measure the reduction in CPU context switches and instruction cycles during idle queue periods.
    * `[x]` Run `loom` to ensure the adaptive backoff/sleep states do not introduce deadlocks or memory visibility delays across the thread barriers.
    * `[x]` Run the final `criterion` benchmark suite across all topologies to map the latency penalty (if any) introduced by the adaptive layer.

---

## 🚀 Future Increments
* **Phase 1 Complete!**

---

## 🐛 Bug Tracking & Resolution Ledger
| Date | Bug / Issue Description | Root Cause | Resolution / Fix Applied |
| :--- | :--- | :--- | :--- |
| 2026-06-25 | Loom caught causality violation in SPMC multi-consumer scan. | Relaxed scan lacked happens-before edge. | Applied `atomic::fence(Ordering::Acquire)` post-scan. |
| 2026-06-25 | Multi-producer contention race avoided via Two-Stage Commit. | Global sequence counter racing. | Implemented `fetch_add` on `claim_seq` paired with slot-level `published_seq` flags. |
*(Append historical SPSC bugs here and preserve this ledger for any SPMC memory/ordering issues encountered)*
| Date | Bug / Issue Description | Root Cause | Resolution / Fix Applied |
| :--- | :--- | :--- | :--- |
| 2026-06-25 | (SPSC) Benchmark compiler lifetime error | `try_consume` closure implicitly returned `&[u8]` | Added `{ black_box(d); }` block to ensure `()` return type. |