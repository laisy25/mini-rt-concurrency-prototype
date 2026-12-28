//! Feasibility prototype for a "concurrency runtime bug fixing" benchmark task.
//!
//! Two variants are compiled from the same public API:
//!   * default: reference (fixed) implementation
//!   * `--features buggy`: the implementation that ships in the task repo
//!
//! The task under construction is deliberately std-only so the judge container
//! can build and test it with no network access.

pub mod semaphore {
    #[cfg(not(feature = "buggy"))]
    include!("semaphore_fixed.rs");
    #[cfg(feature = "buggy")]
    include!("semaphore_buggy.rs");
}

pub mod executor {
    #[cfg(not(feature = "buggy"))]
    include!("executor_fixed.rs");
    #[cfg(feature = "buggy")]
    include!("executor_buggy.rs");
}
