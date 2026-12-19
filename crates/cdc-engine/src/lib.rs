//! The pipeline: Receiver Actor, Sink Actor and the Supervisor that runs and restarts them.
//!
//! It knows the outside only through the interfaces of `cdc-core`, so the same code runs
//! against PostgreSQL and against the in-memory implementations of `cdc-testkit`.
//!
//! Rules that keep a run repeatable under Tokio's paused clock (notes/v0.3-spec.md 3.4):
//! - time is read and awaited through `tokio::time` only (`clippy.toml` forbids the std clock);
//! - every `select!` is `biased`, in the order stop, durable position, input;
//! - randomness comes from the seed given to the Supervisor;
//! - no threads are started here.
pub mod receiver_actor;
pub mod sink_actor;
pub mod supervisor;
