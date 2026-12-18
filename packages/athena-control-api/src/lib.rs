//! Rust control/API backend foundation for Athena.
//!
//! This crate owns browser/CLI/API product semantics. It composes the durable
//! control, runtime/gateway, and daemon-runtime crates behind one bounded Rust
//! backend topology.

/// Immutable package identity shared by public version reporting and the
/// daemon compatibility handshake. Release builds stamp Cargo metadata before
/// compiling; source builds retain the checked-in development baseline.
pub const PACKAGE_VERSION: &str = env!("CARGO_PKG_VERSION");

#[cfg(test)]
#[path = "../../athena-core-control-service/test_support/postgres_fixtures.rs"]
pub(crate) mod test_support;

#[cfg(test)]
mod team_access_tests;

pub mod accounting;
mod application_error;
pub mod architecture;
pub mod artifacts;
pub mod artifacts_read;
pub mod artifacts_write;
pub mod auth;
pub mod auth_routes;
mod branch_retirement;
pub(crate) mod claimed_mutation_target;
pub mod cluster_lease;
pub mod code_bundles;
pub mod code_publication;
pub mod code_resolution;
pub mod commands;
pub mod compute;
pub mod compute_actions;
mod compute_lifecycle;
mod compute_notifications;
pub mod config;
mod control_notifications;
pub mod credentials;
mod daemon_recovery;
pub mod data_plane;
pub mod db;
pub mod discovery;
pub mod domains;
pub mod edge;
pub mod edition;
pub(crate) mod endpoint_command_journal;
pub mod endpoint_fabric;
pub mod endpoint_transport;
pub mod events;
mod execution_value_budget;
mod execution_value_delivery;
pub mod gates;
pub mod health_routes;
pub mod http;
pub mod inference_auth;
pub mod inference_catalog;
mod inference_thinking;
pub mod inspector_bundles;
pub mod inspector_proxy;
pub mod interactive_guard;
pub mod invariants;
mod json_yaml;
pub mod labs_read;
pub mod labs_write;
pub mod live_fanout;
pub mod logging;
pub mod maintenance;
mod managed_blob_read;
mod managed_json_array;
mod materialization_io;
mod mcp;
pub mod models_catalog;
pub mod notes;
pub mod notifications;
pub mod oidc;
pub mod openapi;
pub mod overlay_inspectors;
mod policy_evaluator;
pub mod preflight;
pub mod product;
pub mod rbac_routes;
pub mod references;
#[cfg(test)]
mod retained_failure_upgrade_tests;
pub mod run_api;
pub mod run_engine;
pub(crate) mod run_launch_identity;
pub(crate) mod run_notifications;
pub mod runner;
pub mod runs;
pub mod runs_browser;
pub mod runtime;
pub mod scheduler;
pub mod session_api;
pub mod session_attachments;
pub mod session_fanout;
pub mod session_image_tools;
pub(crate) mod session_notifications;
pub(crate) mod session_process_tools;
pub(crate) mod session_python_tools;
pub mod session_stream;
mod session_stream_cursor;
pub mod session_tool_executor;
pub mod session_web_tools;
pub mod sessions;
pub mod sessions_read;
mod signed_page_token;
pub mod storage_cleanup;
pub(crate) mod stream_connection_guard;
pub mod teams;
mod tool_application;
mod tool_inspection;
pub mod turn_driver;
pub mod usage_reads;
pub(crate) mod workflow_contract;
pub mod workflows;
mod workspace_notifications;
pub mod workspaces;
pub mod workspaces_control;
pub mod workspaces_read;

pub use application_error::{ApplicationError, FieldViolation};
pub use architecture::{target_topology, Plane, PlaneKind, TargetTopology};
pub use domains::{domain_modules, DomainModule};
pub use http::{ApiForm, ApiJson, ApiPath, ApiQuery, OptionalApiJson};
pub use invariants::{validate_launch_boundary, LaunchBoundary};
