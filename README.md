# mini-rt concurrency prototype

A small, self-contained Rust work sample for authoring a **concurrency runtime · bug fixing**
benchmark task. This repository is a feasibility prototype (built while preparing a proposal),
not the finished task package.

The crate is `std`-only, so it builds and tests with no network access:

* `tests/semaphore_spec.rs` — 10 deterministic tests driven by manual `Future::poll`
  (cancellation before/after a permit grant, FIFO fairness, `close` semantics, and
  re-entrant wakers that must not be invoked while the internal lock is held).
* `tests/executor_spec.rs` — 2 deterministic tests for wake coalescing, including the
  classic "task wakes itself inside `poll`" lost-wakeup race.

The same public API has two implementations, selected by cargo feature:

* default — reference implementation
* `buggy` — implementation with the defects that the benchmark task would ship

## Reproduce

```bash
cargo test                                  # reference: 12 passing
cargo test --features buggy                 # defects: 7 failing
```

Offline container reproduction (no registry access):

```bash
docker run --rm --network none -v "$PWD":/work -w /work \
  -e CARGO_TARGET_DIR=/tmp/target rust:1.88-slim \
  bash -c 'cargo test --color never; cargo test --color never --features buggy'
```

Recorded runs are in `logs/`.

## Defects demonstrated by the `buggy` feature

Semaphore (`src/semaphore_buggy.rs`):

1. `Acquire` has no `Drop`: a queued waiter is never unlinked and a granted-but-unpolled
   future leaks its permits.
2. `acquire` takes free permits even when a queue exists (barging), starving an older
   larger request.
3. `close` invokes wakers while holding the internal mutex, so a re-entrant waker deadlocks,
   and it leaves stale `available_permits()`.

Executor (`src/executor_buggy.rs`):

4. The `scheduled` flag stays set while the task is being polled, so a self-wake emitted
   during `poll` is coalesced away and the task is never polled again.

The reference variants of both files (`semaphore_fixed.rs`, `executor_fixed.rs`) contain
the corresponding fixes.

## Layout

```
src/lib.rs                 feature switch
src/semaphore_buggy.rs     task-repo implementation
src/semaphore_fixed.rs     reference implementation
src/executor_buggy.rs      task-repo implementation
src/executor_fixed.rs      reference implementation
tests/semaphore_spec.rs    deterministic contract tests
tests/executor_spec.rs     deterministic wake-coalescing tests
logs/                      recorded online-container runs
```

## Provenance and license

All code, tests and logs in this repository were written for this work sample and are
original. No third-party code, data, credentials or pre-existing assets are included.
Released under the MIT license (`LICENSE`), which permits use, modification, distribution
and inclusion in AI training and evaluation material.
