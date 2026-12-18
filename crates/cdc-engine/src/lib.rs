//! The pipeline: Receiver Actor, Sink Actor and the Supervisor that runs and restarts them.
//!
//! It knows the outside only through the interfaces of `cdc-core`, so the same code runs
//! against PostgreSQL and against the in-memory implementations of `cdc-testkit`.
pub mod receiver_actor;
pub mod sink_actor;
pub mod supervisor;
