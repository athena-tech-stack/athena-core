use std::time::Duration;

use athena_core_control::{validate_stored_session_question, StoredSessionQuestionPayload};
use athena_core_control_service::store::{
    lab_access,
    session_api_authority::{self, AuthorizedAgent},
    session_receipts::{MessageReceiptTurnProjection, PendingTurnRequest},
    StoreError,
};
use serde::Deserialize;
use serde_json::Value;
use tokio::sync::broadcast;
use uuid::Uuid;

use crate::run_api::{ApplicationError, RunCaller};

use super::reads::principal;
use super::{
    AgentApprovalFileChange, AgentApprovalRequest, AgentApprovalRequestKind, AgentQuestion,
    AgentQuestionOption, AgentQuestionRequest, AgentTurn, AgentTurnStatus, SessionApplication,
    TurnPendingRequest,
};

const WAIT_MAX_DURATION: Duration = Duration::from_secs(4 * 60 * 60);
const WAIT_RECONCILE_INTERVAL: Duration = Duration::from_secs(2);

#[derive(Deserialize)]
struct PermissionPublicRequest {
    request_id: String,
    kind: String,
    summary: String,
    #[serde(default)]
    reason: Option<String>,
    #[serde(default)]
    tool_name: Option<String>,
    #[serde(default)]
    parameters: Option<Value>,
    #[serde(default)]
    command: Vec<String>,
    #[serde(default)]
    cwd: Option<String>,
    #[serde(default)]
    file_changes: Vec<PermissionFileChange>,
}

#[derive(Deserialize)]
struct PermissionFileChange {
    path: String,
    kind: String,
}

impl SessionApplication {
    /// Bounded observation of the same receipt used by the blocking wait API.
    /// Pending work returns None; this does not enqueue or wake an Agent.
    pub(crate) async fn inspect_turn(
        &self,
        caller: &RunCaller,
        receipt_id: Uuid,
    ) -> Result<Option<AgentTurn>, ApplicationError> {
        let (_, projection) = self
            .authorized_receipt_projection(caller, receipt_id)
            .await?;
        project_turn(projection)
    }

    /// Wait for the causal outcome of one exact durable send receipt.
    ///
    /// The process-wide PostgreSQL listener fans transaction-coupled wakes
    /// into a bounded in-memory channel before this method's authoritative
    /// reread. A slow reconciliation tick covers listener reconnect gaps
    /// without reserving one database connection per waiter. The deployment
    /// lease and hard lifetime bound cap the complete unary surface.
    pub(crate) async fn wait_for_turn(
        &self,
        caller: &RunCaller,
        receipt_id: Uuid,
    ) -> Result<AgentTurn, ApplicationError> {
        let (authorized, initial) = self
            .authorized_receipt_projection(caller, receipt_id)
            .await?;
        if let Some(turn) = project_turn(initial)? {
            return Ok(turn);
        }
        let team_id = lab_access::lab_team_id(self.store.pool(), authorized.authority.lab_id)
            .await
            .map_err(application_store_error)?;
        let admission = crate::interactive_guard::acquire_connection(
            self.store.pool(),
            self.runtime.process_id,
            team_id,
            authorized.authority.principal_user_id,
            "agent_turn_wait",
            &format!("agent_receipt:{receipt_id}"),
            self.interactive_connection_capacity,
        )
        .await
        .map_err(super::application::store_error)?;
        let lease_id = admission.lease_id.ok_or_else(|| {
            ApplicationError::known_resource_exhausted(
                "interactive_connection_capacity",
                "Interactive wait capacity is temporarily full",
            )
        })?;
        let mut guard = crate::interactive_guard::InteractiveConnectionGuard::new(
            self.store.pool().clone(),
            lease_id,
            self.runtime.process_id,
        );

        let mut receipt_changes = self
            .gateway
            .session_fanout()
            .ok_or_else(|| {
                ApplicationError::known_internal("Agent turn wait fanout is not configured")
            })?
            .subscribe_receipt_changes();
        let deadline = tokio::time::Instant::now() + WAIT_MAX_DURATION;
        loop {
            let (current_authority, projection) = self
                .authorized_receipt_projection(caller, receipt_id)
                .await?;
            if current_authority.agent_id != authorized.agent_id
                || current_authority.session_id != authorized.session_id
            {
                return Err(ApplicationError::known_not_found(
                    "AgentMessageReceipt",
                    receipt_id,
                ));
            }
            if let Some(turn) = project_turn(projection)? {
                guard.close().await;
                return Ok(turn);
            }
            let reconcile = tokio::time::sleep(WAIT_RECONCILE_INTERVAL);
            tokio::pin!(reconcile);
            loop {
                let lease_lost = guard.lease_lost();
                tokio::select! {
                    _ = tokio::time::sleep_until(deadline) => {
                        guard.close().await;
                        return Err(ApplicationError::known_unavailable(
                            "turn_wait_deadline",
                            "Agent turn wait reached its maximum lifetime",
                        ));
                    }
                    _ = lease_lost.cancelled() => {
                        return Err(ApplicationError::known_unavailable(
                            "interactive_lease_lost",
                            "Agent turn wait lease is no longer current",
                        ));
                    }
                    _ = &mut reconcile => break,
                    notification = receipt_changes.recv() => {
                        match notification {
                            Ok(transcript_id) if transcript_id == authorized.agent_id => break,
                            Ok(_) => continue,
                            Err(broadcast::error::RecvError::Lagged(_)) => break,
                            Err(broadcast::error::RecvError::Closed) => {
                                return Err(ApplicationError::known_unavailable(
                                    "turn_wait_unavailable",
                                    "Agent turn wait is temporarily unavailable",
                                ));
                            }
                        }
                    }
                }
            }
        }
    }

    async fn authorized_receipt_projection(
        &self,
        caller: &RunCaller,
        receipt_id: Uuid,
    ) -> Result<(AuthorizedAgent, MessageReceiptTurnProjection), ApplicationError> {
        let mut tx = self
            .store
            .pool()
            .begin()
            .await
            .map_err(super::application::store_error)?;
        let geometry =
            athena_core_control_service::store::session_receipts::message_receipt_geometry_tx(
                &mut tx, receipt_id,
            )
            .await
            .map_err(application_store_error)?;
        let authorized = session_api_authority::authorize_agent_historical_read_tx(
            &mut tx,
            self.store.authorization(),
            &principal(caller),
            geometry.transcript_id,
        )
        .await
        .map_err(|error| receipt_authority_error(error, receipt_id))?;
        if authorized.session_id != geometry.session_id {
            return Err(ApplicationError::known_not_found(
                "AgentMessageReceipt",
                receipt_id,
            ));
        }
        let mut projection =
            athena_core_control_service::store::session_receipts::message_receipt_turn_tx(
                &mut tx, receipt_id,
            )
            .await
            .map_err(application_store_error)?;
        if projection.transcript_id != authorized.agent_id
            || projection.session_id != authorized.session_id
        {
            return Err(ApplicationError::known_not_found(
                "AgentMessageReceipt",
                receipt_id,
            ));
        }
        tx.commit().await.map_err(super::application::store_error)?;
        // Only humans can answer requests. A delegated wait follows the
        // receipt across these intermediate states to its terminal result.
        if matches!(caller, RunCaller::ManagedAgent(_)) && projection.pending_request.is_some() {
            projection.pending_request = None;
            projection.owner_status = Some("processing".into());
        }
        Ok((authorized, projection))
    }
}

fn receipt_authority_error(error: StoreError, receipt_id: Uuid) -> ApplicationError {
    match error {
        StoreError::NotFound { .. } | StoreError::Forbidden(_) => {
            ApplicationError::known_not_found("AgentMessageReceipt", receipt_id)
        }
        other => application_store_error(other),
    }
}

fn project_turn(
    projection: MessageReceiptTurnProjection,
) -> Result<Option<AgentTurn>, ApplicationError> {
    if let Some(pending) = projection.pending_request {
        let pending_request = project_pending_request(pending)?;
        let status = match pending_request {
            TurnPendingRequest::Approval(_) => AgentTurnStatus::WaitingForApproval,
            TurnPendingRequest::Question(_) => AgentTurnStatus::WaitingForInput,
        };
        return Ok(Some(AgentTurn {
            final_text: None,
            receipt_id: projection.receipt_id,
            agent_id: projection.transcript_id,
            turn_id: projection.turn_id,
            status,
            pending_request: Some(pending_request),
        }));
    }
    let causal_status = projection
        .owner_status
        .as_deref()
        .unwrap_or(projection.receipt_status.as_str());
    let status = match causal_status {
        "completed" | "processed" => Some(AgentTurnStatus::Completed),
        "failed" | "dropped" => Some(AgentTurnStatus::Failed),
        "interrupted" => Some(AgentTurnStatus::Interrupted),
        "pending" | "processing" => None,
        other => {
            return Err(ApplicationError::known_internal(format!(
                "Agent receipt has invalid directive status {other}"
            )))
        }
    };
    Ok(status.map(|status| AgentTurn {
        final_text: projection.final_text,
        receipt_id: projection.receipt_id,
        agent_id: projection.transcript_id,
        turn_id: projection.turn_id,
        status,
        pending_request: None,
    }))
}

pub(crate) fn project_pending_request(
    pending: PendingTurnRequest,
) -> Result<TurnPendingRequest, ApplicationError> {
    let ordinal = u32::try_from(pending.ordinal)
        .map_err(|_| ApplicationError::known_internal("Pending request ordinal is invalid"))?;
    let total = u32::try_from(pending.total)
        .map_err(|_| ApplicationError::known_internal("Pending request count is invalid"))?;
    match pending.kind.as_str() {
        "permission_request" => {
            let public = pending
                .payload
                .get("public_request")
                .cloned()
                .ok_or_else(|| {
                    ApplicationError::known_internal(
                        "Permission request has no canonical public projection",
                    )
                })?;
            let public: PermissionPublicRequest =
                serde_json::from_value(public).map_err(|error| {
                    ApplicationError::known_internal(format!(
                        "Permission request projection is invalid: {error}"
                    ))
                })?;
            if public.request_id != pending.request_id {
                return Err(ApplicationError::known_internal(
                    "Permission request identity is inconsistent",
                ));
            }
            let kind = match public.kind.as_str() {
                "tool" => AgentApprovalRequestKind::Tool,
                "command" => AgentApprovalRequestKind::Command,
                "file_change" => AgentApprovalRequestKind::FileChange,
                _ => {
                    return Err(ApplicationError::known_internal(
                        "Permission request kind is invalid",
                    ))
                }
            };
            Ok(TurnPendingRequest::Approval(AgentApprovalRequest {
                request_id: public.request_id,
                kind,
                summary: public.summary,
                reason: public.reason,
                tool_name: public.tool_name,
                parameters: public.parameters,
                command: public.command,
                cwd: public.cwd,
                file_changes: public
                    .file_changes
                    .into_iter()
                    .map(|change| AgentApprovalFileChange {
                        path: change.path,
                        kind: change.kind,
                    })
                    .collect(),
                ordinal,
                total,
            }))
        }
        "session_question" => {
            let question: StoredSessionQuestionPayload = serde_json::from_value(pending.payload)
                .map_err(|error| {
                    ApplicationError::known_internal(format!(
                        "Session question projection is invalid: {error}"
                    ))
                })?;
            validate_stored_session_question(&question).map_err(|error| {
                ApplicationError::known_internal(format!(
                    "Session question projection is invalid: {error}"
                ))
            })?;
            if question.request_id != pending.request_id {
                return Err(ApplicationError::known_internal(
                    "Session question identity is inconsistent",
                ));
            }
            Ok(TurnPendingRequest::Question(AgentQuestionRequest {
                request_id: question.request_id,
                questions: question
                    .questions
                    .into_iter()
                    .map(|question| AgentQuestion {
                        question_id: question.id,
                        question: question.question,
                        header: question.header,
                        options: question
                            .options
                            .into_iter()
                            .map(|option| AgentQuestionOption {
                                label: option.label,
                                description: option.description,
                            })
                            .collect(),
                        multi_select: question.multi_select,
                        allow_other: question.allow_other,
                        secret: question.secret,
                    })
                    .collect(),
                ordinal,
                total,
            }))
        }
        _ => Err(ApplicationError::known_internal(
            "Pending Agent request kind is invalid",
        )),
    }
}

fn application_store_error(error: StoreError) -> ApplicationError {
    super::application::application_store_error(error)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn projection(status: &str) -> MessageReceiptTurnProjection {
        MessageReceiptTurnProjection {
            receipt_id: Uuid::new_v4(),
            session_id: Uuid::new_v4(),
            transcript_id: Uuid::new_v4(),
            receipt_status: status.to_string(),
            owner_directive_id: None,
            owner_status: None,
            turn_id: None,
            turn_phase: None,
            final_text: None,
            pending_request: None,
        }
    }

    #[test]
    fn terminal_status_is_receipt_scoped() {
        assert_eq!(
            project_turn(projection("completed"))
                .unwrap()
                .unwrap()
                .status,
            AgentTurnStatus::Completed
        );
        assert_eq!(
            project_turn(projection("interrupted"))
                .unwrap()
                .unwrap()
                .status,
            AgentTurnStatus::Interrupted
        );
        assert!(project_turn(projection("pending")).unwrap().is_none());
    }
}
