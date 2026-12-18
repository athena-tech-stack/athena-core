//! Rust-owned workspace discovery.
//!
//! Language scanners remain disposable processes supplied by the repository's
//! own language environment. This module owns command-driven configuration,
//! invocation, protocol validation, and supervision.

mod admission;
mod config;
mod coordinator;
mod scanner;

pub use config::*;
pub use coordinator::*;
pub use scanner::*;
