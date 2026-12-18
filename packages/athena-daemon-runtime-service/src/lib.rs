mod attempt_diagnostics;
pub mod cli;
mod clone_ownership;
pub mod control_client;
pub mod credentials;
pub mod discovery;
pub mod endpoint_application;
pub mod endpoint_runtime;
pub mod endpoint_transport;
pub mod execution;
mod failure_projection;
mod git_refs;
pub mod identity;
pub mod inspector;
pub mod journal;
pub mod kubernetes;
pub mod lifecycle;
mod process_environment;
pub mod profile;
pub mod runner_capabilities;
mod runner_config;
mod self_update;
pub mod workspace;

#[cfg(test)]
mod daemon_fault_tests;
