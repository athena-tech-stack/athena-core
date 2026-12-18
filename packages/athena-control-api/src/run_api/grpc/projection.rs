//! Canonical projections from Run application/store rows into protobuf messages.
//!
//! This module contains no transport orchestration. The gRPC adapter owns
//! authentication, request decoding, RPC lifecycle, and status mapping; these
//! helpers own only the outbound wire representation.

use athena_core_control::{
    AttachmentSourceRevision, PublishedRefSelector, RunLaunchSource, RunStatus,
};
use athena_core_control_service::store::{
    EventProjectionRow, RunApiNamedOutputRow, RunApiSnapshotRow,
};
use athena_proto::run::v1 as pb;
use athena_proto::{common::v1 as common_pb, execution::v1 as execution_pb};
use uuid::Uuid;

use super::super::wire::timestamp;
use super::super::wire_events::event_payload;
use super::super::wire_profile::encode_profile_spec;
use super::super::{ApplicationError, EventPage};

pub(super) fn run_snapshot(row: RunApiSnapshotRow) -> pb::RunSnapshot {
    pb::RunSnapshot {
        run_id: row.run_id.to_string(),
        lab_id: row.lab_id.to_string(),
        workflow_key: row.workflow_key,
        launch_source: Some(run_launch_source(row.launch_source)),
        resource_version: row.resource_version,
        status: run_status(row.status),
        is_terminal: row.is_terminal,
        failure: row.failure.map(run_failure),
        held_node_ids: row.held_node_ids,
        pause_review_id: row.pause_review_id.map(|id| id.to_string()),
        held_review_ids: row.held_review_ids.into_iter().collect(),
        held_input_schemas_json: row.held_input_schemas_json.into_iter().collect(),
        pause_input_schema_json: row.pause_input_schema.map(|schema| schema.to_string()),
        created_at: Some(timestamp(row.created_at)),
        started_at: row.started_at.map(timestamp),
        completed_at: row.completed_at.map(timestamp),
        capabilities: Some(pb::RunCapabilities {
            can_start: row.capabilities.can_start,
            can_pause: row.capabilities.can_pause,
            can_resume: row.capabilities.can_resume,
            can_kill: row.capabilities.can_kill,
        }),
    }
}

fn run_launch_source(source: RunLaunchSource) -> pb::RunLaunchSource {
    let source = match source {
        RunLaunchSource::PublishedRef {
            repo_id,
            repo_url,
            requested_ref,
            commit_sha,
        } => {
            let requested_ref = match requested_ref {
                PublishedRefSelector::Branch { branch_name } => {
                    pb::published_run_launch_source::RequestedRef::BranchName(branch_name)
                }
                PublishedRefSelector::Commit { commit_sha } => {
                    pb::published_run_launch_source::RequestedRef::RequestedCommitSha(commit_sha)
                }
            };
            pb::run_launch_source::Source::Published(pb::PublishedRunLaunchSource {
                repo_id,
                repo_url,
                resolved_commit_sha: commit_sha,
                requested_ref: Some(requested_ref),
            })
        }
        RunLaunchSource::Attachment {
            attachment_id,
            workspace_id,
            authoring_context_id,
            repo_id,
            repo_url,
            branch_name,
            revision,
        } => {
            let revision = match revision {
                AttachmentSourceRevision::Preparing {
                    observed_head_sha,
                    is_dirty,
                } => pb::attachment_run_launch_source::Revision::Preparing(
                    pb::PreparingAttachmentRevision {
                        observed_head_sha,
                        is_dirty,
                    },
                ),
                AttachmentSourceRevision::Published { commit_sha } => {
                    pb::attachment_run_launch_source::Revision::Published(
                        pb::PublishedAttachmentRevision { commit_sha },
                    )
                }
            };
            pb::run_launch_source::Source::Attachment(pb::AttachmentRunLaunchSource {
                attachment_id: attachment_id.to_string(),
                workspace_id: workspace_id.to_string(),
                authoring_context_id: authoring_context_id.to_string(),
                repo_id,
                repo_url,
                branch_name,
                revision: Some(revision),
            })
        }
    };
    pb::RunLaunchSource {
        source: Some(source),
    }
}

pub(super) fn run_failure(
    failure: athena_core_control::Failure,
) -> athena_proto::common::v1::Failure {
    crate::application_error::encode_protocol_failure(failure)
}

pub(super) fn run_profile(
    profile: athena_core_control_service::store::run_profiles::RunProfileRow,
) -> Result<pb::RunProfile, ApplicationError> {
    let read_only_yaml = crate::json_yaml::json_value_to_yaml(&profile.document)
        .map_err(|error| ApplicationError::known_internal(error.to_string()))?;
    Ok(pb::RunProfile {
        profile_id: profile.id.to_string(),
        lab_id: profile.lab_id.to_string(),
        name: profile.name,
        spec: Some(encode_profile_spec(&profile.document)?),
        created_at: Some(timestamp(profile.created_at)),
        read_only_yaml,
    })
}

pub(super) fn project_named_output(
    run_id: Uuid,
    output: RunApiNamedOutputRow,
) -> Result<execution_pb::NamedExecutionOutput, ApplicationError> {
    let value = crate::workflow_contract::encode_logical_value(&output.value);
    Ok(execution_pb::NamedExecutionOutput {
        name: output.name.clone(),
        output: Some(execution_pb::ExecutionOutput {
            execution_output_id: output.execution_output_id.to_string(),
            run_id: run_id.to_string(),
            execution_attempt_id: output.execution_attempt_id.map(|id| id.to_string()),
            node_id: output.node_id,
            output_name: output.name,
            resolution_origin: crate::execution_value_delivery::output_resolution_origin(
                &output.resolution_origin,
            )?,
            value: Some(value),
            source_execution_output_id: output.source_execution_output_id.map(|id| id.to_string()),
        }),
    })
}

pub(super) fn run_status(status: RunStatus) -> i32 {
    match status {
        RunStatus::Preparing => pb::RunStatus::Preparing as i32,
        RunStatus::Created => pb::RunStatus::Created as i32,
        RunStatus::Running => pb::RunStatus::Running as i32,
        RunStatus::Paused => pb::RunStatus::Paused as i32,
        RunStatus::Killing => pb::RunStatus::Killing as i32,
        RunStatus::Succeeded => pb::RunStatus::Succeeded as i32,
        RunStatus::Failed => pb::RunStatus::Failed as i32,
        RunStatus::Killed => pb::RunStatus::Killed as i32,
    }
}

pub(super) fn event_page(page: EventPage) -> Result<pb::RunEventPage, ApplicationError> {
    let events = page
        .events
        .into_iter()
        .map(run_event)
        .collect::<Result<Vec<_>, _>>()?;
    Ok(pb::RunEventPage {
        events,
        page: Some(common_pb::PageResponse {
            next_page_token: page.next_page_token,
        }),
    })
}

pub(crate) fn run_event(event: EventProjectionRow) -> Result<pb::RunEvent, ApplicationError> {
    let id = u64::try_from(event.id)
        .map_err(|_| ApplicationError::known_internal("event ID is negative"))?;
    let run_sequence = u64::try_from(event.run_sequence)
        .map_err(|_| ApplicationError::known_internal("Run event sequence is negative"))?;
    let display = athena_core_control::event_display_projection(
        &event.event_type,
        event.event_name.as_deref(),
        &event.payload,
    );
    Ok(pb::RunEvent {
        event_id: id,
        run_id: event.run_id.to_string(),
        run_sequence,
        execution_attempt_id: event.execution_attempt_id.map(|id| id.to_string()),
        event_name: event.event_name,
        node_id: event.node_id,
        created_at: Some(timestamp(event.created_at)),
        payload: Some(event_payload(&event.event_type, &event.payload)?),
        display: Some(pb::RunEventDisplay {
            category: display.category,
            severity: event_display_severity(display.severity)? as i32,
            summary: display.summary,
            detail: display.detail,
        }),
    })
}

fn event_display_severity(severity: &str) -> Result<pb::RunEventDisplaySeverity, ApplicationError> {
    match severity {
        "debug" => Ok(pb::RunEventDisplaySeverity::Debug),
        "info" => Ok(pb::RunEventDisplaySeverity::Info),
        "success" => Ok(pb::RunEventDisplaySeverity::Success),
        "warning" => Ok(pb::RunEventDisplaySeverity::Warning),
        "error" => Ok(pb::RunEventDisplaySeverity::Error),
        other => Err(ApplicationError::known_internal(format!(
            "event display has unsupported severity {other:?}"
        ))),
    }
}
