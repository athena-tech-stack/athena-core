//! Shared public gRPC edge policy.
//!
//! Public Protobuf services use one authentication decoder, UUID validator,
//! and `google.rpc.Status` projection. Application services remain
//! transport-neutral and receive the same [`RunCaller`] authority regardless
//! of the resource family being addressed.

use athena_core_control::{
    grpc_caller_policy::{authorize_grpc_caller, GrpcCallerKind, GrpcSurface},
    ComputeEndpointActionAttemptMatchKind,
};
use athena_core_control_service::store::{
    ActionAttemptCapability, ActionAttemptIdentity, ActionAttemptMatch,
};
use athena_proto::{common::v1 as common_pb, google::rpc as rpc_pb};
use axum::http::{header::AUTHORIZATION, HeaderMap, HeaderValue};
use prost::Message;
use tonic::metadata::MetadataMap;
use tonic::{Code, Request, Status};
use uuid::Uuid;

use super::{ApplicationError, RunCaller};

const ACTION_METADATA: [&str; 4] = [
    "x-athena-dispatch-id",
    "x-athena-execution-attempt-id",
    "x-athena-compute-endpoint-id",
    "x-athena-compute-endpoint-backend-id",
];

pub(crate) async fn authenticate_caller<T>(
    pool: &sqlx::PgPool,
    auth: &crate::auth::AuthConfig,
    request: &Request<T>,
    execution_claim_lease_ttl_seconds: i32,
) -> Result<RunCaller, Status> {
    let metadata = request.metadata();
    if ACTION_METADATA
        .iter()
        .any(|name| metadata.contains_key(*name))
    {
        return action_caller(metadata, execution_claim_lease_ttl_seconds)
            .map_err(application_status);
    }

    let authorization = required_metadata(metadata, "authorization").map_err(application_status)?;
    if let Some(prefix) = authorization.get(..7) {
        if prefix.eq_ignore_ascii_case("bearer ") {
            let token = authorization[7..].trim();
            if !token.is_empty() {
                if let Some(scope) = crate::auth::mcp_repl::authenticate(pool, auth, token)
                    .await
                    .map_err(application_status)?
                {
                    return Ok(RunCaller::McpRepl(scope));
                }
                if let Some(agent) = crate::auth::authenticate_agent_repl_jwt(pool, auth, token)
                    .await
                    .map_err(application_status)?
                {
                    return Ok(RunCaller::ManagedAgent(Box::new(agent)));
                }
            }
        }
    }
    let mut headers = HeaderMap::new();
    let authorization = HeaderValue::from_str(&authorization).map_err(|_| {
        application_status(ApplicationError::known_unauthenticated(
            "Invalid authorization metadata",
        ))
    })?;
    headers.insert(AUTHORIZATION, authorization);
    match crate::auth::authenticate_api_caller(pool, auth, &headers).await {
        Ok(principal) => Ok(RunCaller::from_authenticated_principal(principal)),
        Err(error) => Err(application_status(error.into())),
    }
}

pub(crate) fn caller_policy_kind(caller: &RunCaller) -> GrpcCallerKind {
    match caller {
        RunCaller::Human { .. } => GrpcCallerKind::Human,
        RunCaller::McpRepl(_) => GrpcCallerKind::McpRepl,
        RunCaller::ApiCredential(_) => GrpcCallerKind::ApiCredential,
        RunCaller::Action { .. } => GrpcCallerKind::BlockAction,
        RunCaller::ManagedAgent(_) => GrpcCallerKind::ManagedAgent,
    }
}

pub(crate) fn enforce_grpc_surface(caller: &RunCaller, surface: GrpcSurface) -> Result<(), Status> {
    authorize_grpc_caller(caller_policy_kind(caller), surface)
        .map_err(|reason| application_status(ApplicationError::known_forbidden(reason)))
}

pub(crate) async fn authenticate_caller_for_surface<T>(
    pool: &sqlx::PgPool,
    auth: &crate::auth::AuthConfig,
    request: &Request<T>,
    execution_claim_lease_ttl_seconds: i32,
    surface: GrpcSurface,
) -> Result<RunCaller, Status> {
    let caller =
        authenticate_caller(pool, auth, request, execution_claim_lease_ttl_seconds).await?;
    enforce_grpc_surface(&caller, surface)?;
    Ok(caller)
}

pub(crate) async fn authenticate_human_caller<T>(
    pool: &sqlx::PgPool,
    auth: &crate::auth::AuthConfig,
    request: &Request<T>,
) -> Result<Uuid, Status> {
    let metadata = request.metadata();
    if ACTION_METADATA
        .iter()
        .any(|name| metadata.contains_key(*name))
    {
        return Err(application_status(ApplicationError::known_unauthenticated(
            "Human authentication required",
        )));
    }
    let authorization = required_metadata(metadata, "authorization").map_err(application_status)?;
    let mut headers = HeaderMap::new();
    let authorization = HeaderValue::from_str(&authorization).map_err(|_| {
        application_status(ApplicationError::known_unauthenticated(
            "Invalid authorization metadata",
        ))
    })?;
    headers.insert(AUTHORIZATION, authorization);
    match crate::auth::authenticate_human_user(pool, auth, &headers).await {
        Ok(user) => Ok(user.user_id),
        Err(error) => Err(application_status(error.into())),
    }
}

pub(super) fn action_caller(
    metadata: &MetadataMap,
    execution_claim_lease_ttl_seconds: i32,
) -> Result<RunCaller, ApplicationError> {
    if execution_claim_lease_ttl_seconds <= 0 {
        return Err(ApplicationError::known_internal(
            "execution claim lease TTL is not configured",
        ));
    }
    let dispatch_id = required_metadata(metadata, "x-athena-dispatch-id")?;
    let authorization = required_metadata(metadata, "authorization")?;
    let token = match authorization.get(..7) {
        Some(prefix) if prefix.eq_ignore_ascii_case("bearer ") => authorization[7..].trim(),
        _ => "",
    };
    if token.is_empty() {
        return Err(ApplicationError::known_unauthenticated(
            "Compute attempt action token required",
        ));
    }
    let capability = ActionAttemptCapability::new(token)
        .map_err(|_| ApplicationError::known_unauthenticated("Invalid action capability"))?;
    Ok(RunCaller::Action {
        action_match: ActionAttemptMatch {
            identity: ActionAttemptIdentity {
                execution_attempt_id: action_uuid(metadata, "x-athena-execution-attempt-id")?,
                compute_endpoint_id: action_uuid(metadata, "x-athena-compute-endpoint-id")?,
                compute_endpoint_backend_id: action_uuid(
                    metadata,
                    "x-athena-compute-endpoint-backend-id",
                )?,

                dispatch_id,
                capability,
            },
            accepted_statuses:
                athena_core_control::compute_endpoint_action_attempt_match_accepted_statuses(
                    ComputeEndpointActionAttemptMatchKind::Startable,
                ),
        },
    })
}

fn action_uuid(metadata: &MetadataMap, name: &'static str) -> Result<Uuid, ApplicationError> {
    let value = required_metadata(metadata, name)?;
    Uuid::parse_str(&value)
        .map_err(|_| {
            ApplicationError::known_unauthenticated(format!("{name} must be a non-nil UUID"))
        })
        .and_then(|value| {
            if value.is_nil() {
                Err(ApplicationError::known_unauthenticated(format!(
                    "{name} must be a non-nil UUID"
                )))
            } else {
                Ok(value)
            }
        })
}

fn required_metadata(
    metadata: &MetadataMap,
    name: &'static str,
) -> Result<String, ApplicationError> {
    let values = metadata.get_all(name).iter().collect::<Vec<_>>();
    if values.len() != 1 {
        return Err(ApplicationError::known_unauthenticated(format!(
            "{name} metadata must appear exactly once"
        )));
    }
    values[0]
        .to_str()
        .ok()
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_string)
        .ok_or_else(|| ApplicationError::known_unauthenticated(format!("Invalid {name} metadata")))
}

pub(crate) fn parse_uuid(value: &str, field: &str) -> Result<Uuid, ApplicationError> {
    let parsed = Uuid::parse_str(value).map_err(|_| {
        ApplicationError::known_invalid("invalid_uuid", field, format!("{field} must be a UUID"))
    })?;
    if parsed.is_nil() {
        return Err(ApplicationError::known_invalid(
            "invalid_uuid",
            field,
            format!("{field} must not be the nil UUID"),
        ));
    }
    Ok(parsed)
}

pub(crate) fn application_status(error: ApplicationError) -> Status {
    error.report_terminal_failure();
    let code = match error.failure.kind {
        athena_core_control::FailureKind::InvalidArgument => Code::InvalidArgument,
        athena_core_control::FailureKind::Unauthenticated => Code::Unauthenticated,
        athena_core_control::FailureKind::PermissionDenied => Code::PermissionDenied,
        athena_core_control::FailureKind::NotFound => Code::NotFound,
        athena_core_control::FailureKind::Conflict
            if error.failure.code
                == athena_core_control_service::store::StoreConflictKind::EndpointSessionSuperseded
                    .code() =>
        {
            Code::Aborted
        }
        athena_core_control::FailureKind::Conflict
            if error.failure.code == "idempotency_conflict" =>
        {
            Code::AlreadyExists
        }
        athena_core_control::FailureKind::Conflict
        | athena_core_control::FailureKind::FailedPrecondition => Code::FailedPrecondition,
        athena_core_control::FailureKind::ResourceExhausted => Code::ResourceExhausted,
        athena_core_control::FailureKind::Unavailable => Code::Unavailable,
        athena_core_control::FailureKind::Internal
            if error.status() == axum::http::StatusCode::NOT_IMPLEMENTED =>
        {
            Code::Unimplemented
        }
        athena_core_control::FailureKind::Internal => Code::Internal,
    };
    let mut details = vec![prost_types::Any {
        type_url: "type.googleapis.com/athena.common.v1.Failure".to_string(),
        value: crate::application_error::encode_protocol_failure(error.failure.clone())
            .encode_to_vec(),
    }];
    if !error.field_violations.is_empty() {
        details.push(prost_types::Any {
            type_url: "type.googleapis.com/google.rpc.BadRequest".to_string(),
            value: rpc_pb::BadRequest {
                field_violations: error
                    .field_violations
                    .into_iter()
                    .map(|violation| rpc_pb::bad_request::FieldViolation {
                        field: violation.field,
                        description: violation.description,
                    })
                    .collect(),
            }
            .encode_to_vec(),
        });
    }
    if let Some(reason) = cursor_failure_reason(&error.failure.code) {
        details.push(prost_types::Any {
            type_url: "type.googleapis.com/athena.common.v1.CursorFailure".to_string(),
            value: common_pb::CursorFailure {
                reason: reason as i32,
            }
            .encode_to_vec(),
        });
    }
    let status = rpc_pb::Status {
        code: code as i32,
        message: error.failure.message.clone(),
        details,
    };
    Status::with_details(code, error.failure.message, status.encode_to_vec().into())
}

fn cursor_failure_reason(code: &str) -> Option<common_pb::CursorFailureReason> {
    match code {
        "invalid_page_token" | "invalid_resume_token" => {
            Some(common_pb::CursorFailureReason::Invalid)
        }
        "page_token_scope_mismatch" | "resume_token_scope_mismatch" => {
            Some(common_pb::CursorFailureReason::ScopeMismatch)
        }
        "event_cursor_state_invalid" => Some(common_pb::CursorFailureReason::StateMismatch),
        "event_retention_gap" => Some(common_pb::CursorFailureReason::OutsideRetention),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::auth::ManagedAgentCaller;

    #[test]
    fn mcp_kernel_uses_the_delegated_caller_policy() {
        let kernel = RunCaller::McpRepl(
            athena_core_control_service::store::session_api_authority::McpReplScope {
                grant_id: Uuid::new_v4(),
                user_id: Uuid::new_v4(),
                resource: "https://example.test/mcp".into(),
                lab_id: Uuid::new_v4(),
                session_id: Uuid::new_v4(),
            },
        );
        assert_eq!(caller_policy_kind(&kernel), GrpcCallerKind::McpRepl);
        assert_eq!(
            enforce_grpc_surface(&kernel, GrpcSurface::InferenceService)
                .unwrap_err()
                .code(),
            Code::PermissionDenied
        );
    }

    #[test]
    fn managed_agent_surface_enforcement_admits_delegation_and_blocks_inference() {
        let managed = RunCaller::ManagedAgent(Box::new(ManagedAgentCaller {
            agent_id: Uuid::new_v4(),
            owner_user_id: Uuid::new_v4(),
            lab_id: Uuid::new_v4(),
            session_id: Uuid::new_v4(),
        }));
        for allowed in [
            GrpcSurface::RunService,
            GrpcSurface::RunEventService,
            GrpcSurface::RunProfileService,
            GrpcSurface::RepoService,
            GrpcSurface::SessionService,
            GrpcSurface::AgentService,
        ] {
            assert!(enforce_grpc_surface(&managed, allowed).is_ok());
        }
        {
            let denied = GrpcSurface::InferenceService;
            let status = enforce_grpc_surface(&managed, denied)
                .expect_err("ManagedAgent must be rejected on denied surface");
            assert_eq!(status.code(), Code::PermissionDenied);
        }

        let human = RunCaller::Human {
            user_id: Uuid::new_v4(),
        };
        for surface in GrpcSurface::ALL {
            assert!(enforce_grpc_surface(&human, surface).is_ok());
        }
    }
}
