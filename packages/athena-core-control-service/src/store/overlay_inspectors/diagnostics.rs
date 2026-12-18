//! Bounded observations on the existing attached-inspector identity.

use std::collections::HashSet;

use athena_core_control::LabAction;
use athena_json_contracts::inspector::{InspectorRequestContext, ValidateContract};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use sqlx::{types::Json, PgPool};
use uuid::Uuid;

use super::{row_from_tuple, OverlayInspectorRow, OverlaySurfaceTarget, StoreError};
use crate::store::{authorization::AuthorizationService, lab_access, session_lifecycle};

const MAX_DIAGNOSTIC_RUNS: usize = 1000;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum InspectorDiagnosticKind {
    Runtime,
    UncaughtError,
    UnhandledRejection,
    Bridge,
    Data,
    Build,
    Bootstrap,
    Load,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct InspectorDiagnosticInput {
    pub kind: InspectorDiagnosticKind,
    pub recoverable: bool,
    pub message: String,
    pub stack: Option<String>,
    pub bundle_fingerprint: Option<String>,
    pub run_ids: Vec<Uuid>,
    pub request_context: Option<InspectorRequestContext>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct InspectorDiagnostic {
    pub received_at: DateTime<Utc>,
    pub kind: InspectorDiagnosticKind,
    pub recoverable: bool,
    pub message: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub stack: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub bundle_fingerprint: Option<String>,
    pub run_ids: Vec<Uuid>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub request_context: Option<InspectorRequestContext>,
}

/// Bound encoded fields, including JSON escapes, before constructing a record.
/// Even 1000 admitted Run IDs plus the largest fields fit inside 64 KiB.
fn bounded_text(text: &str, max_json_bytes: usize) -> String {
    let mut bytes = 2; // JSON string delimiters
    text.chars()
        .map(|character| {
            if character == '\0' {
                '\u{fffd}'
            } else {
                character
            }
        })
        .take_while(|character| {
            bytes += match character {
                '"' | '\\' | '\n' | '\r' | '\t' | '\u{08}' | '\u{0c}' => 2,
                character if character.is_control() && (*character as u32) < 32 => 6,
                character => character.len_utf8(),
            };
            bytes <= max_json_bytes
        })
        .collect()
}

impl InspectorDiagnosticInput {
    fn into_observation(mut self) -> Result<InspectorDiagnostic, StoreError> {
        if self.message.trim().is_empty() || self.run_ids.len() > MAX_DIAGNOSTIC_RUNS {
            return Err(StoreError::Validation(
                "diagnostics require a message and at most 1000 admitted Runs".into(),
            ));
        }
        if let Some(context) = &self.request_context {
            context
                .validate_contract("request_context")
                .map_err(StoreError::Validation)?;
            if serde_json::to_vec(context)
                .map_err(|error| StoreError::Validation(error.to_string()))?
                .len()
                > 8192
            {
                return Err(StoreError::Validation(
                    "diagnostic request context must fit within 8192 encoded bytes".into(),
                ));
            }
        }
        if self.bundle_fingerprint.as_ref().is_some_and(|fingerprint| {
            fingerprint.len() != 71
                || !fingerprint.starts_with("sha256:")
                || !fingerprint[7..]
                    .bytes()
                    .all(|byte| byte.is_ascii_hexdigit() && !byte.is_ascii_uppercase())
        }) {
            return Err(StoreError::Validation(
                "bundle_fingerprint must be the SHA-256 identity of the served bundle".into(),
            ));
        }
        let mut seen = HashSet::new();
        self.run_ids.retain(|id| seen.insert(*id));
        Ok(InspectorDiagnostic {
            received_at: Utc::now(),
            kind: self.kind,
            recoverable: self.recoverable,
            message: bounded_text(&self.message, 4096),
            stack: self.stack.map(|stack| bounded_text(&stack, 8192)),
            bundle_fingerprint: self.bundle_fingerprint,
            run_ids: self.run_ids,
            request_context: self.request_context,
        })
    }
}

pub async fn append_diagnostic(
    pool: &PgPool,
    authorization: &AuthorizationService,
    target: OverlaySurfaceTarget,
    inspector_id: Uuid,
    input: InspectorDiagnosticInput,
) -> Result<(), StoreError> {
    let observation = input.into_observation()?;
    let mut tx = pool.begin().await?;
    lab_access::require_lab_access_tx(
        &mut tx,
        authorization,
        target.lab_id,
        target.user_id,
        LabAction::ManageOverlayInspectors,
    )
    .await?;
    lab_access::require_lab_access_tx(
        &mut tx,
        authorization,
        target.lab_id,
        target.user_id,
        LabAction::ViewRuns,
    )
    .await?;
    let attachment =
        session_lifecycle::lock_active_session_attachment(&mut tx, target.attachment_id).await?;
    let lab_id = sqlx::query_scalar!(
        "SELECT lab_id FROM athena_sessions WHERE id = $1",
        attachment.session_id,
    )
    .fetch_one(&mut *tx)
    .await?;
    if attachment.user_id != target.user_id || lab_id != target.lab_id {
        return Err(StoreError::NotFound {
            entity: "Session attachment",
            id: target.attachment_id,
        });
    }
    // The containing Lab permission is locked above; admit only Runs in that
    // same scope. Deleted/foreign Runs cannot become diagnostic context.
    let admitted = sqlx::query_scalar!(
        "SELECT id FROM runs WHERE id = ANY($1) AND lab_id = $2 FOR KEY SHARE",
        &observation.run_ids,
        target.lab_id,
    )
    .fetch_all(&mut *tx)
    .await?;
    if admitted.len() != observation.run_ids.len() {
        return Err(StoreError::Validation(
            "diagnostic Runs must belong to the inspector's Lab".into(),
        ));
    }
    let updated = sqlx::query!(
        r#"
        UPDATE overlay_inspectors inspector
        SET recent_diagnostics = (
            SELECT COALESCE(jsonb_agg(retained.value ORDER BY retained.ordinality), '[]'::jsonb)
            FROM (
                SELECT value, ordinality,
                       row_number() OVER (ORDER BY ordinality DESC) AS newest_position,
                       sum(octet_length(value::text) + 2) OVER (ORDER BY ordinality DESC) AS total_bytes
                FROM jsonb_array_elements(inspector.recent_diagnostics || jsonb_build_array($3::jsonb))
                     WITH ORDINALITY
            ) retained
            WHERE retained.newest_position <= 20 AND retained.total_bytes <= 65536
        )
        WHERE inspector.id = $1 AND inspector.attachment_id = $2 AND inspector.created_by = $4
        "#,
        inspector_id, target.attachment_id, Json(&observation) as _, target.user_id,
    ).execute(&mut *tx).await?;
    if updated.rows_affected() != 1 {
        return Err(StoreError::NotFound {
            entity: "Overlay inspector",
            id: inspector_id,
        });
    }
    tx.commit().await?;
    Ok(())
}

#[derive(Debug, Clone, Serialize)]
pub struct OverlayInspectorSummary {
    pub id: Uuid,
    pub attachment_id: Uuid,
    pub source_id: String,
    pub package_name: String,
    pub display_name: Option<String>,
    pub diagnostic_count: i32,
    pub last_diagnostic_at: Option<DateTime<Utc>>,
}

pub async fn list_session_inspectors(
    pool: &PgPool,
    session_id: Uuid,
    user_id: Uuid,
    attachment_id: Option<Uuid>,
    limit: i64,
    offset: i64,
) -> Result<Vec<OverlayInspectorSummary>, StoreError> {
    if !(1..=101).contains(&limit) || offset < 0 {
        return Err(StoreError::Validation("invalid inspector page".into()));
    }
    Ok(sqlx::query_as!(
        OverlayInspectorSummary,
        r#"
        SELECT inspector.id, inspector.attachment_id, inspector.source_id,
               inspector.package_name, inspector.display_name,
               jsonb_array_length(inspector.recent_diagnostics) AS "diagnostic_count!",
               (inspector.recent_diagnostics->-1->>'received_at')::timestamptz AS last_diagnostic_at
        FROM overlay_inspectors inspector
        JOIN session_attachments attachment ON attachment.id = inspector.attachment_id
        JOIN athena_sessions session ON session.id = attachment.session_id
        JOIN effective_lab_members member ON member.lab_id = session.lab_id AND member.user_id = $2
        WHERE session.id = $1 AND session.archived_at IS NULL AND session.archive_operation_id IS NULL
          AND attachment.user_id = $2 AND inspector.created_by = $2
          AND ($3::uuid IS NULL OR attachment.id = $3)
        ORDER BY inspector.created_at, inspector.id LIMIT $4 OFFSET $5
        "#,
        session_id, user_id, attachment_id, limit, offset,
    ).fetch_all(pool).await?)
}

#[derive(Debug, Clone, Serialize)]
pub struct OverlayInspectorInspection {
    pub inspector: OverlayInspectorRow,
    pub recent_diagnostics: Vec<InspectorDiagnostic>,
}

pub async fn inspect_overlay_inspector(
    pool: &PgPool,
    session_id: Uuid,
    user_id: Uuid,
    inspector_id: Uuid,
) -> Result<OverlayInspectorInspection, StoreError> {
    let row = sqlx::query!(
        r#"
        SELECT inspector.id, inspector.package_name, inspector.source_id, inspector.source_kind,
               inspector.workspace_id, inspector.attachment_id, inspector.display_name,
               inspector.inputs, inspector.created_at, inspector.updated_at,
               inspector.recent_diagnostics AS "recent_diagnostics: Json<Vec<InspectorDiagnostic>>"
        FROM overlay_inspectors inspector
        JOIN session_attachments attachment ON attachment.id = inspector.attachment_id
        JOIN athena_sessions session ON session.id = attachment.session_id
        JOIN effective_lab_members member ON member.lab_id = session.lab_id AND member.user_id = $2
        WHERE session.id = $1 AND session.archived_at IS NULL AND session.archive_operation_id IS NULL
          AND attachment.user_id = $2 AND inspector.created_by = $2 AND inspector.id = $3
        "#,
        session_id, user_id, inspector_id,
    ).fetch_optional(pool).await?.ok_or(StoreError::NotFound {
        entity: "Overlay inspector", id: inspector_id,
    })?;
    Ok(OverlayInspectorInspection {
        inspector: row_from_tuple((
            row.id,
            row.package_name,
            row.source_id,
            row.source_kind,
            row.workspace_id,
            row.attachment_id,
            row.display_name,
            row.inputs,
            row.created_at,
            row.updated_at,
        )),
        recent_diagnostics: row.recent_diagnostics.0,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn input() -> serde_json::Value {
        json!({
            "kind": "data", "recoverable": true, "message": "request deadline exceeded",
            "run_ids": [Uuid::new_v4()],
            "request_context": {
                "failure_id": Uuid::new_v4(), "request_id": Uuid::new_v4(),
                "operation": "search_artifacts", "subscription_id": "artifacts_1",
                "phase": "response_body", "route": "POST inspector-sessions/query",
                "deadline_ms": 5000, "queue_elapsed_ms": 60000, "active_elapsed_ms": 5000,
                "attempt": 2, "filters": {"tags": ["summary"], "truncated": false}
            }
        })
    }

    #[test]
    fn request_context_survives_retention_without_duplicating_run_selection() {
        let value = input();
        let observation = serde_json::from_value::<InspectorDiagnosticInput>(value.clone())
            .unwrap()
            .into_observation()
            .unwrap();
        let retained = serde_json::to_value(&observation).unwrap();
        assert_eq!(retained["request_context"], value["request_context"]);
        assert_eq!(retained["run_ids"], value["run_ids"]);
        assert_eq!(
            serde_json::from_value::<InspectorDiagnostic>(retained).unwrap(),
            observation
        );
    }

    #[test]
    fn request_context_rejects_unknown_fields_invalid_ids_and_unbounded_strings() {
        for (field, bad) in [
            ("session_key", json!("must not be collected")),
            ("request_id", json!("not-a-uuid")),
            ("subscription_id", json!("x".repeat(257))),
            ("phase", json!("guessed_network_failure")),
            ("active_elapsed_ms", json!(-1)),
        ] {
            let mut value = input();
            value["request_context"][field] = bad;
            let accepted = serde_json::from_value::<InspectorDiagnosticInput>(value)
                .ok()
                .and_then(|input| input.into_observation().ok());
            assert!(accepted.is_none(), "must reject {field}");
        }
        let mut oversized = input();
        oversized["request_context"]["filters"]["tags"] = json!(vec!["😀".repeat(256); 32]);
        assert!(
            serde_json::from_value::<InspectorDiagnosticInput>(oversized)
                .unwrap()
                .into_observation()
                .is_err()
        );
    }

    #[test]
    fn historical_observations_without_request_context_remain_readable() {
        let value = json!({"kind":"data", "recoverable":true, "message":"old failure",
            "run_ids":[], "received_at":"2026-11-09T06:11:03Z"});
        let diagnostic: InspectorDiagnostic = serde_json::from_value(value.clone()).unwrap();
        assert!(diagnostic.request_context.is_none());
        assert_eq!(serde_json::to_value(diagnostic).unwrap(), value);
    }
}
