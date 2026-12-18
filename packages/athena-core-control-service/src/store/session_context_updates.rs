//! Ordered model context and the durable receipt for each assigned sample.

use super::{session_lifecycle, session_runtime_claims, session_turns, StoreError};
use athena_core_control::{inference::ThinkingChoice, turn_call_planning::SessionAttachmentRoute};
use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};
use sqlx::PgPool;
use std::collections::BTreeMap;
use uuid::Uuid;

/// Mutable inputs to a model sample that cannot be reconstructed from transcript rows.
#[derive(Serialize, Deserialize)]
pub struct SampleBindings {
    pub history_through_seq: i64,
    pub approval_mode: String,
    pub thinking: Option<ThinkingChoice>,
    pub attachments: Vec<SessionAttachmentRoute>,
    pub visible_tool_revisions: BTreeMap<String, String>,
}

pub enum PreparedContext {
    Fresh {
        receipt: SampleReceipt,
        item: Option<session_turns::TurnContextTranscriptItem>,
    },
    Replay {
        bindings: SampleBindings,
        context_seq: i64,
    },
}

pub struct PrepareContext<'a> {
    pub session_id: Uuid,
    pub transcript_id: Uuid,
    pub directive_id: Uuid,
    pub generation: i64,
    pub facts: &'a Map<String, Value>,
    pub bindings: SampleBindings,
}

/// A proposed transcript row. It becomes replayable at worker assignment.
pub struct SampleReceipt {
    session_id: Uuid,
    transcript_id: Uuid,
    generation: i64,
    seq: i32,
    payload: Value,
    visible: bool,
}

pub async fn prepare_sample_context(
    pool: &PgPool,
    claim: &session_runtime_claims::TranscriptDriverClaim,
    sample: PrepareContext<'_>,
) -> Result<PreparedContext, StoreError> {
    let mut tx = pool.begin().await?;
    session_lifecycle::lock_active_transcript_for_session(
        &mut tx,
        sample.session_id,
        sample.transcript_id,
    )
    .await?;
    session_runtime_claims::require_transcript_claim_tx(&mut tx, claim, sample.transcript_id)
        .await?;
    let generation = sqlx::query_scalar!(
        "SELECT context_generation FROM session_transcripts WHERE id = $1",
        sample.transcript_id
    )
    .fetch_one(&mut *tx)
    .await?;
    if generation != sample.generation {
        return Err(StoreError::TurnModelSnapshotChanged);
    }
    let turn = sqlx::query_scalar!(
        "SELECT MAX(turn_index) FROM session_turns WHERE transcript_id = $1",
        sample.transcript_id
    )
    .fetch_one(&mut *tx)
    .await?;
    let step = json!([sample.directive_id, generation, turn]);
    let previous = sqlx::query!(
        "SELECT seq, payload FROM session_transcript_items WHERE transcript_id = $1 AND kind = 'session_context' ORDER BY seq DESC LIMIT 1", sample.transcript_id
    ).fetch_optional(&mut *tx).await?;
    if let Some(row) = previous.filter(|row| row.payload["step"] == step) {
        let bindings = serde_json::from_value(row.payload["bindings"].clone())
            .map_err(|e| StoreError::Internal(format!("invalid sampled context bindings: {e}")))?;
        tx.commit().await?;
        return Ok(PreparedContext::Replay {
            bindings,
            context_seq: i64::from(row.seq),
        });
    }
    let baseline = sqlx::query_scalar!(
        "SELECT payload->'facts' FROM session_transcript_items WHERE transcript_id = $1 AND kind = 'session_context' AND visible_to_model ORDER BY seq DESC LIMIT 1",
        sample.transcript_id
    ).fetch_optional(&mut *tx).await?.flatten();
    let delta = context_delta(baseline.as_ref().and_then(Value::as_object), sample.facts);
    let visible = delta.is_some();
    let payload = match &delta {
        Some(change) => {
            json!({"step":step, "bindings":sample.bindings, "facts":sample.facts, "change":change})
        }
        None => json!({"step":step,"bindings":sample.bindings}),
    };
    let frontier = sqlx::query!(
        r#"SELECT COALESCE(MAX(seq), 0) + 1 AS "next_seq!",
                  MAX(seq) FILTER (WHERE visible_to_model AND kind != 'compaction_summary') AS last_visible
           FROM session_transcript_items WHERE transcript_id = $1"#,
        sample.transcript_id
    ).fetch_one(&mut *tx).await?;
    if frontier
        .last_visible
        .is_some_and(|seq| i64::from(seq) > sample.bindings.history_through_seq)
    {
        return Err(StoreError::TurnModelSnapshotChanged);
    }
    let seq = frontier.next_seq;
    tx.commit().await?;
    Ok(PreparedContext::Fresh {
        receipt: SampleReceipt {
            session_id: sample.session_id,
            transcript_id: sample.transcript_id,
            generation,
            seq,
            payload,
            visible,
        },
        item: delta.map(|change| session_turns::TurnContextTranscriptItem {
            seq: i64::from(seq),
            role: "user".into(),
            kind: "session_context".into(),
            turn_id: String::new(),
            payload: change,
        }),
    })
}

impl SampleReceipt {
    /// Commit the prepared row at its original position in a short, self-contained
    /// transaction without holding any worker handoff lock across database I/O.
    pub async fn commit(
        self,
        pool: &PgPool,
        claim: &session_runtime_claims::TranscriptDriverClaim,
    ) -> Result<(), StoreError> {
        let mut tx = pool.begin().await?;
        session_lifecycle::lock_active_transcript_for_session(
            &mut tx,
            self.session_id,
            self.transcript_id,
        )
        .await?;
        session_runtime_claims::require_transcript_claim_tx(&mut tx, claim, self.transcript_id)
            .await?;
        let inserted = sqlx::query!(
            "INSERT INTO session_transcript_items (id, session_id, transcript_id, seq, role, kind, payload, visible_to_ui, visible_to_model) \
             SELECT $1,$2,t.id,$4,'user','session_context',$5,false,$6 FROM session_transcripts t \
             WHERE t.id = $3 AND t.context_generation = $7 \
             AND (SELECT COALESCE(MAX(seq),0)+1 FROM session_transcript_items WHERE transcript_id = t.id) = $4",
            Uuid::new_v4(), self.session_id, self.transcript_id, self.seq, self.payload, self.visible, self.generation
        ).execute(&mut *tx).await?;
        if inserted.rows_affected() == 0 {
            return Err(StoreError::TurnModelSnapshotChanged);
        }
        tx.commit().await?;
        Ok(())
    }
}

fn context_delta(before: Option<&Map<String, Value>>, after: &Map<String, Value>) -> Option<Value> {
    let Some(before) = before else {
        return Some(json!({"initial": after}));
    };
    if before == after {
        return None;
    }
    let changed: Map<String, Value> = after
        .iter()
        .filter(|(k, v)| before.get(*k) != Some(*v))
        .map(|(k, v)| (k.clone(), v.clone()))
        .collect();
    let removed: Vec<_> = before.keys().filter(|k| !after.contains_key(*k)).collect();
    Some(json!({"updated":changed, "removed":removed}))
}
