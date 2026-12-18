use crate::signed_page_token::{canonical_uuid, invalid_token, SignedPageToken};
use chrono::{DateTime, SecondsFormat, Utc};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::run_api::ApplicationError;

const CODEC: SignedPageToken = SignedPageToken {
    version: "ap2",
    key_label: b"athena:agent-page-token:ap2",
};

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Payload {
    session_id: String,
    principal_user_id: String,
    authority_scope: AuthorityScope,
    include_unlisted: bool,
    before_created_at: String,
    before_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub(super) enum AuthorityScope {
    Human,
    ManagedAgent { agent_id: Uuid },
    Action,
}

pub(super) fn encode(
    secret: &str,
    session_id: Uuid,
    principal_user_id: Uuid,
    authority_scope: AuthorityScope,
    include_unlisted: bool,
    before: (DateTime<Utc>, Uuid),
) -> String {
    let payload = Payload {
        session_id: session_id.to_string(),
        principal_user_id: principal_user_id.to_string(),
        authority_scope,
        include_unlisted,
        before_created_at: before.0.to_rfc3339_opts(SecondsFormat::Micros, true),
        before_id: before.1.to_string(),
    };
    CODEC.encode(secret, &payload)
}

pub(super) fn decode(
    token: &str,
    secret: &str,
    expected_session_id: Uuid,
    expected_principal_user_id: Uuid,
    expected_authority_scope: &AuthorityScope,
    expected_include_unlisted: bool,
) -> Result<Option<(DateTime<Utc>, Uuid)>, ApplicationError> {
    let Some(parsed): Option<Payload> = CODEC.decode(token, secret)? else {
        return Ok(None);
    };
    let session_id = canonical_uuid(&parsed.session_id)?;
    let principal_user_id = canonical_uuid(&parsed.principal_user_id)?;
    if session_id != expected_session_id || principal_user_id != expected_principal_user_id {
        return Err(ApplicationError::known(
            athena_core_control::FailureKind::InvalidArgument,
            "page_token_scope_mismatch",
            "page_token does not belong to this Session and caller",
        ));
    }
    if &parsed.authority_scope != expected_authority_scope
        || parsed.include_unlisted != expected_include_unlisted
    {
        return Err(ApplicationError::known(
            athena_core_control::FailureKind::InvalidArgument,
            "page_token_scope_mismatch",
            "page_token does not belong to this Session, caller authority, and listing filters",
        ));
    }
    let before_created_at = DateTime::parse_from_rfc3339(&parsed.before_created_at)
        .map_err(|_| invalid_token())?
        .with_timezone(&Utc);
    if before_created_at.to_rfc3339_opts(SecondsFormat::Micros, true) != parsed.before_created_at {
        return Err(invalid_token());
    }
    Ok(Some((
        before_created_at,
        canonical_uuid(&parsed.before_id)?,
    )))
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::DurationRound;

    #[test]
    fn retired_collection_tokens_require_a_fresh_agent_listing() {
        let session_id = Uuid::new_v4();
        let user_id = Uuid::new_v4();
        let old = SignedPageToken {
            version: "cp2",
            key_label: b"athena:chat-page-token:cp2",
        };
        let token = old.encode(
            "secret",
            &Payload {
                session_id: session_id.to_string(),
                principal_user_id: user_id.to_string(),
                authority_scope: AuthorityScope::Human,
                include_unlisted: false,
                before_created_at: "2026-01-01T00:00:00.000000Z".to_string(),
                before_id: Uuid::new_v4().to_string(),
            },
        );
        assert!(decode(
            &token,
            "secret",
            session_id,
            user_id,
            &AuthorityScope::Human,
            false
        )
        .is_err());
    }

    #[test]
    fn page_token_round_trip_is_scoped_and_tamper_evident() {
        let session_id = Uuid::new_v4();
        let user_id = Uuid::new_v4();
        let before = (
            Utc::now()
                .duration_trunc(chrono::Duration::microseconds(1))
                .unwrap(),
            Uuid::new_v4(),
        );
        let authority_scope = AuthorityScope::Human;
        let token = encode(
            "secret",
            session_id,
            user_id,
            authority_scope.clone(),
            false,
            before,
        );
        assert_eq!(
            decode(
                &token,
                "secret",
                session_id,
                user_id,
                &authority_scope,
                false
            )
            .unwrap(),
            Some(before)
        );
        assert!(decode(
            &token,
            "secret",
            session_id,
            user_id,
            &authority_scope,
            true
        )
        .is_err());
        assert!(decode(
            &format!("{token}x"),
            "secret",
            session_id,
            user_id,
            &authority_scope,
            false,
        )
        .is_err());
        assert!(decode(
            &token,
            "secret",
            session_id,
            Uuid::new_v4(),
            &authority_scope,
            false,
        )
        .is_err());
        assert!(decode(
            &token,
            "secret",
            session_id,
            user_id,
            &AuthorityScope::Action,
            false,
        )
        .is_err());
    }
}
