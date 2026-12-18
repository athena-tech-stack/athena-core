use crate::signed_page_token::{canonical_uuid, invalid_token, SignedPageToken};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::{run_api::ApplicationError, session_api::AgentItemPageAnchor};

const CODEC: SignedPageToken = SignedPageToken {
    version: "aip1",
    key_label: b"athena:agent-item-page-token:aip1",
};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub(super) enum AuthorityScope {
    Human,
    ManagedAgent {
        agent_id: Uuid,
    },
    Action {
        controller_run_id: Uuid,
        controller_node_id: String,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum PageAnchor {
    Beginning,
    Latest,
}

impl From<AgentItemPageAnchor> for PageAnchor {
    fn from(value: AgentItemPageAnchor) -> Self {
        match value {
            AgentItemPageAnchor::Beginning => Self::Beginning,
            AgentItemPageAnchor::Latest => Self::Latest,
        }
    }
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Payload {
    agent_id: String,
    turn_id: Option<String>,
    principal_user_id: String,
    authority_scope: AuthorityScope,
    page_anchor: PageAnchor,
    snapshot_sequence: i32,
    snapshot_ui_visibility_generation: i64,
    stream_position: i64,
    sequence_cursor: i32,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct Position {
    pub snapshot_sequence: i32,
    pub snapshot_ui_visibility_generation: i64,
    pub stream_position: i64,
    pub sequence_cursor: i32,
}

pub(super) fn encode(
    secret: &str,
    agent_id: Uuid,
    turn_id: Option<Uuid>,
    principal_user_id: Uuid,
    authority_scope: AuthorityScope,
    page_anchor: AgentItemPageAnchor,
    position: Position,
) -> String {
    let payload = Payload {
        agent_id: agent_id.to_string(),
        turn_id: turn_id.map(|id| id.to_string()),
        principal_user_id: principal_user_id.to_string(),
        authority_scope,
        page_anchor: page_anchor.into(),
        snapshot_sequence: position.snapshot_sequence,
        snapshot_ui_visibility_generation: position.snapshot_ui_visibility_generation,
        stream_position: position.stream_position,
        sequence_cursor: position.sequence_cursor,
    };
    CODEC.encode(secret, &payload)
}

pub(super) fn decode(
    token: &str,
    secret: &str,
    expected_agent_id: Uuid,
    expected_turn_id: Option<Uuid>,
    expected_principal_user_id: Uuid,
    expected_authority_scope: &AuthorityScope,
    expected_page_anchor: AgentItemPageAnchor,
) -> Result<Option<Position>, ApplicationError> {
    let Some(parsed): Option<Payload> = CODEC.decode(token, secret)? else {
        return Ok(None);
    };
    if canonical_uuid(&parsed.agent_id)? != expected_agent_id
        || parsed.turn_id.as_deref().map(canonical_uuid).transpose()? != expected_turn_id
        || canonical_uuid(&parsed.principal_user_id)? != expected_principal_user_id
        || &parsed.authority_scope != expected_authority_scope
        || parsed.page_anchor != expected_page_anchor.into()
    {
        return Err(ApplicationError::known(
            athena_core_control::FailureKind::InvalidArgument,
            "page_token_scope_mismatch",
            "page_token does not belong to this Agent selector and caller",
        ));
    }
    if parsed.snapshot_sequence < 0
        || parsed.snapshot_ui_visibility_generation < 1
        || parsed.stream_position < 0
        || parsed.sequence_cursor < 0
        || parsed.sequence_cursor > parsed.snapshot_sequence
    {
        return Err(invalid_token());
    }
    Ok(Some(Position {
        snapshot_sequence: parsed.snapshot_sequence,
        snapshot_ui_visibility_generation: parsed.snapshot_ui_visibility_generation,
        stream_position: parsed.stream_position,
        sequence_cursor: parsed.sequence_cursor,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn retired_item_tokens_require_a_fresh_history_snapshot() {
        let agent_id = Uuid::new_v4();
        let user_id = Uuid::new_v4();
        let old = SignedPageToken {
            version: "cip3",
            key_label: b"athena:chat-item-page-token:cip3",
        };
        let token = old.encode(
            "secret",
            &serde_json::json!({
                "chat_id": agent_id, "turn_id": null, "principal_user_id": user_id,
                "authority_scope": {"kind": "human"}, "page_anchor": "latest",
                "snapshot_sequence": 42, "snapshot_ui_visibility_generation": 9,
                "stream_position": 84, "sequence_cursor": 7,
            }),
        );
        assert!(decode(
            &token,
            "secret",
            agent_id,
            None,
            user_id,
            &AuthorityScope::Human,
            AgentItemPageAnchor::Latest
        )
        .is_err());
    }

    #[test]
    fn item_page_token_is_snapshot_and_selector_scoped() {
        let agent_id = Uuid::new_v4();
        let turn_id = Uuid::new_v4();
        let user_id = Uuid::new_v4();
        let scope = AuthorityScope::Human;
        let position = Position {
            snapshot_sequence: 42,
            snapshot_ui_visibility_generation: 9,
            stream_position: 84,
            sequence_cursor: 7,
        };
        let token = encode(
            "secret",
            agent_id,
            Some(turn_id),
            user_id,
            scope.clone(),
            AgentItemPageAnchor::Latest,
            position,
        );
        assert_eq!(
            decode(
                &token,
                "secret",
                agent_id,
                Some(turn_id),
                user_id,
                &scope,
                AgentItemPageAnchor::Latest,
            )
            .unwrap(),
            Some(position)
        );
        assert!(decode(
            &token,
            "secret",
            agent_id,
            None,
            user_id,
            &scope,
            AgentItemPageAnchor::Latest,
        )
        .is_err());
        assert!(decode(
            &token,
            "secret",
            agent_id,
            Some(turn_id),
            Uuid::new_v4(),
            &scope,
            AgentItemPageAnchor::Latest,
        )
        .is_err());
        assert!(decode(
            &token,
            "secret",
            agent_id,
            Some(turn_id),
            user_id,
            &scope,
            AgentItemPageAnchor::Beginning,
        )
        .is_err());
        assert!(decode(
            &format!("{token}x"),
            "secret",
            agent_id,
            Some(turn_id),
            user_id,
            &scope,
            AgentItemPageAnchor::Latest,
        )
        .is_err());
    }
}
