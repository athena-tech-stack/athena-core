//! Session stream runtime-plane logic: pure directive/transcript/pending-response
//! decisions, session stream payload builders and validation, and the stateful
//! stream buffer/subscriber/hub types.

mod decisions;
mod hub;
mod payloads;

pub const SESSION_STREAM_IDLE_SLEEP_MS: u64 = 50;

pub use decisions::{
    session_directive_claim_plan, SessionDirectiveClaimCandidate, SessionDirectiveClaimPlan,
};
pub use hub::{
    ConnectReplay, SessionStreamBuffer, SessionStreamHub, SessionStreamNext,
    SessionStreamSubscription, SubscriberQueue,
};
pub use payloads::{
    assistant_text_stream_id, is_terminal_session_stream_payload,
    session_assistant_text_commit_stream_payload, session_assistant_text_delta_stream_payload,
    session_assistant_text_delta_stream_payload_for_stream_key,
    session_assistant_text_reset_stream_payload, session_cleared_stream_payload,
    session_compaction_notice_stream_payload, session_directive_stream_payload,
    session_entry_stream_payload, session_state_stream_payload, session_stream_payload_event_type,
    session_stream_payload_from_value, session_stream_payload_value, SessionStreamEnvelope,
    SessionStreamPayload,
};

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use uuid::Uuid;

    fn id(n: u128) -> Uuid {
        Uuid::from_u128(n)
    }

    fn canonical_entry() -> athena_proto::session::v1::AgentItem {
        use athena_proto::session::v1::{agent_item, AgentAssistantMessage, AgentItem};
        AgentItem {
            id: id(103).to_string(),
            agent_id: id(101).to_string(),
            sequence: 1,
            content: Some(agent_item::Content::AssistantMessage(
                AgentAssistantMessage {
                    text: "hello".into(),
                    stream_id: Some("stream-b".into()),
                },
            )),
            ..Default::default()
        }
    }

    fn canonical_session() -> athena_proto::session::v1::SessionSummary {
        athena_proto::json::from_value(
            json!({"session": {"id": id(90), "title": "Canonical session",
            "authoringPoolVersion": "1"}, "status": "SESSION_ACTIVITY_STATUS_IDLE",
            "openAgentId": id(101), "createdAt": "2026-07-14T00:00:00Z",
            "lastActivity": "2026-07-14T00:00:00Z"}),
        )
        .unwrap()
    }

    fn canonical_transcript() -> athena_proto::session::v1::AgentSummary {
        athena_proto::json::from_value(
            json!({"agent": {"id": id(101), "sessionId": id(90), "modelRouteId": id(91),
            "approvalMode": "AGENT_APPROVAL_MODE_ASK", "createdAt": "2026-07-14T00:00:00Z"},
            "ordinal": 1, "displayName": "Agent 1", "status": "SESSION_ACTIVITY_STATUS_IDLE"}),
        )
        .unwrap()
    }

    fn canonical_directive() -> athena_proto::session::v1::QueueDirectivePreview {
        athena_proto::json::from_value(json!({"directiveId": id(102), "kind": "user_message",
            "deliveryMode": "DIRECTIVE_DELIVERY_MODE_MANUAL",
            "createdAt": "2026-07-14T00:00:00Z", "previewText": "hello"}))
        .unwrap()
    }

    fn canonical_cleared() -> athena_proto::session::v1::SessionClearResponse {
        athena_proto::json::from_value(json!({"openAgentId": id(101), "archivedEntryCount": "4", "clearedPendingDirectiveCount": "1"})).unwrap()
    }

    fn delta_payload(label: &str) -> SessionStreamPayload {
        session_assistant_text_delta_stream_payload(id(102), format!("stream-{label}"), label)
            .expect("delta payload")
    }

    fn payload_json(payload: &SessionStreamPayload) -> serde_json::Value {
        session_stream_payload_value(payload)
    }

    #[test]
    fn replays_events_after_cursor_and_emits_connected_event() {
        let mut buffer = SessionStreamBuffer::new(3);
        let first = buffer.publish(1, delta_payload("one"));
        buffer.publish(2, delta_payload("two"));
        buffer.publish(3, delta_payload("three"));

        let replay = buffer.connect(id(1), Some(first.event_id));
        assert!(replay.resync_required.is_none());
        assert_eq!(
            replay
                .replay
                .iter()
                .map(
                    |envelope| payload_json(&envelope.payload)["assistantTextDelta"]["delta"]
                        .as_str()
                        .unwrap()
                        .to_owned()
                )
                .collect::<Vec<_>>(),
            vec!["two", "three"]
        );
        assert_eq!(
            session_stream_payload_event_type(&replay.connected.payload),
            "connected"
        );
    }

    #[test]
    fn stale_cursor_gets_resync_instead_of_partial_replay() {
        let mut buffer = SessionStreamBuffer::new(2);
        buffer.publish(1, delta_payload("one"));
        buffer.publish(2, delta_payload("two"));
        buffer.publish(3, delta_payload("three"));

        let replay = buffer.connect(id(1), Some(0));
        assert_eq!(
            session_stream_payload_event_type(&replay.resync_required.as_ref().unwrap().payload),
            "resync_required"
        );
        assert!(replay.replay.is_empty());
        assert_eq!(
            replay.connected.event_id,
            replay.resync_required.unwrap().event_id,
        );
    }

    #[test]
    fn cursorless_connection_starts_at_the_current_durable_head() {
        let mut buffer = SessionStreamBuffer::new(2);
        buffer.publish(1, delta_payload("one"));
        buffer.publish(2, delta_payload("two"));

        let replay = buffer.connect(id(1), None);
        assert!(replay.resync_required.is_none());
        assert!(replay.replay.is_empty());
        assert_eq!(replay.connected.event_id, 2);
    }

    #[test]
    fn oldest_candidate_per_kind_preserves_every_claim_plan() {
        fn check(pending: &mut Vec<SessionDirectiveClaimCandidate>, remaining: usize) {
            let mut seen = std::collections::BTreeSet::new();
            let candidates = pending
                .iter()
                .filter(|row| seen.insert(row.kind.clone()))
                .cloned()
                .collect::<Vec<_>>();
            for status in ["idle", "waiting", "error", "processing"] {
                assert_eq!(
                    session_directive_claim_plan(status, pending),
                    session_directive_claim_plan(status, &candidates),
                    "status={status}, queue={pending:?}",
                );
            }
            if remaining == 0 {
                return;
            }
            for kind in [
                "interrupt",
                "user_message",
                "session_response",
                "permission_response",
                "system_event",
            ] {
                pending.push(claim_candidate(&pending.len().to_string(), kind));
                check(pending, remaining - 1);
                pending.pop();
            }
        }
        check(&mut Vec::new(), 7);
    }

    #[test]
    fn session_directive_claim_plan_owns_strict_claim_order() {
        let pending = vec![
            claim_candidate("user-a", "user_message"),
            claim_candidate("system-a", "system_event"),
            claim_candidate("user-b", "user_message"),
            claim_candidate("interrupt-a", "interrupt"),
        ];
        let interrupt = session_directive_claim_plan("idle", &pending);
        assert_eq!(
            interrupt.primary_directive_id.as_deref(),
            Some("interrupt-a")
        );

        let pending_without_interrupt = &pending[0..3];
        let user = session_directive_claim_plan("idle", pending_without_interrupt);
        assert_eq!(user.primary_directive_id.as_deref(), Some("user-a"));

        let response_before_user = vec![
            claim_candidate("response-a", "session_response"),
            claim_candidate("user-a", "user_message"),
        ];
        let manual_response = session_directive_claim_plan("idle", &response_before_user);
        assert_eq!(
            manual_response.primary_directive_id.as_deref(),
            Some("response-a")
        );

        let waiting = session_directive_claim_plan(
            "waiting",
            &[
                claim_candidate("user-a", "user_message"),
                claim_candidate("response-a", "session_response"),
            ],
        );
        assert_eq!(waiting.primary_directive_id.as_deref(), Some("response-a"));

        let error_with_manual_queue = session_directive_claim_plan(
            "error",
            &[
                claim_candidate("user-a", "user_message"),
                claim_candidate("user-b", "user_message"),
            ],
        );
        assert_eq!(
            error_with_manual_queue.primary_directive_id.as_deref(),
            Some("user-a")
        );

        let system_only =
            session_directive_claim_plan("idle", &[claim_candidate("system-a", "system_event")]);
        assert_eq!(
            system_only.primary_directive_id.as_deref(),
            Some("system-a")
        );
    }

    fn claim_candidate(directive_id: &str, kind: &str) -> SessionDirectiveClaimCandidate {
        SessionDirectiveClaimCandidate {
            directive_id: directive_id.to_owned(),
            kind: kind.to_owned(),
        }
    }

    #[test]
    fn canonical_stream_round_trips_and_rejects_ambiguous_or_inconsistent_payloads() {
        let payloads = [
            session_state_stream_payload(canonical_session(), canonical_transcript()).unwrap(),
            session_entry_stream_payload(canonical_entry()).unwrap(),
            session_directive_stream_payload(canonical_directive()).unwrap(),
            session_assistant_text_commit_stream_payload(id(2), "stream-b", canonical_entry())
                .unwrap(),
            session_cleared_stream_payload(canonical_cleared()).unwrap(),
            session_compaction_notice_stream_payload().unwrap(),
            delta_payload("hello"),
        ];
        for payload in payloads {
            assert_eq!(
                session_stream_payload_from_value(payload_json(&payload)).unwrap(),
                payload
            );
        }
        for malformed in [
            json!({}),
            json!({"entry": {}, "deleted": {"agentId": id(101)}}),
            json!({"deleted": {"agentId": "not-a-uuid"}}),
            json!({"compactionNotice": {}, "unknown": 1}),
        ] {
            assert!(session_stream_payload_from_value(malformed).is_err());
        }
        let mut agent = canonical_transcript();
        agent.agent.as_mut().unwrap().session_id = id(999).to_string();
        assert!(session_state_stream_payload(canonical_session(), agent).is_err());
        assert!(session_assistant_text_commit_stream_payload(
            id(2),
            "wrong-stream",
            canonical_entry()
        )
        .is_err());
    }

    #[test]
    fn subscriber_queue_marks_overflow_without_dropping_existing_items() {
        let mut queue = SubscriberQueue::new(1);
        queue.push(SessionStreamEnvelope {
            event_id: 1,
            payload: delta_payload("one"),
        });
        queue.push(SessionStreamEnvelope {
            event_id: 2,
            payload: delta_payload("two"),
        });

        assert!(queue.overflowed());
        assert_eq!(queue.drain()[0].event_id, 1);
    }

    #[test]
    fn hub_queues_published_events_for_subscribers() {
        let mut hub = SessionStreamHub::new(3, 2);
        let subscription = hub.subscribe(id(1), id(10), None);

        let published = hub.publish(
            1,
            session_entry_stream_payload(canonical_entry()).expect("canonical entry payload"),
        );
        let next = hub.next(id(1), subscription.subscriber_id);

        assert_eq!(next.envelope, Some(published));
        assert!(next.active);
        assert!(!next.overflowed);
        assert!(!next.terminal);
        assert_eq!(next.idle_sleep_ms, 0);

        let empty = hub.next(id(1), subscription.subscriber_id);
        assert!(empty.active);
        assert!(empty.envelope.is_none());
        assert_eq!(empty.idle_sleep_ms, SESSION_STREAM_IDLE_SLEEP_MS);
    }

    #[test]
    fn hub_reports_overflow_from_rust_owned_subscriber_queue() {
        let mut hub = SessionStreamHub::new(3, 1);
        let subscription = hub.subscribe(id(1), id(10), None);

        hub.publish(1, delta_payload("one"));
        hub.publish(2, delta_payload("two"));
        let next = hub.next(id(1), subscription.subscriber_id);

        assert!(next.overflowed);
        assert!(next.terminal);
        assert_eq!(next.idle_sleep_ms, 0);
        assert_eq!(
            session_stream_payload_event_type(&next.envelope.unwrap().payload),
            "resync_required"
        );
    }

    #[test]
    fn hub_close_delivers_deleted_to_full_subscriber_queue() {
        let mut hub = SessionStreamHub::new(3, 1);
        let subscription = hub.subscribe(id(1), id(10), None);

        hub.publish(1, delta_payload("one"));
        hub.publish(2, delta_payload("two"));
        hub.close(id(1));
        let next = hub.next(id(1), subscription.subscriber_id);

        assert!(next.terminal);
        assert_eq!(next.idle_sleep_ms, 0);
        assert_eq!(
            session_stream_payload_event_type(&next.envelope.unwrap().payload),
            "deleted"
        );
    }

    #[test]
    fn resync_required_is_minted_by_stream_buffer() {
        let buffer = SessionStreamBuffer::new(2);

        let envelope = buffer.resync_required(id(1));

        assert_eq!(
            session_stream_payload_event_type(&envelope.payload),
            "resync_required"
        );
        assert_eq!(buffer.head_event_id(), envelope.event_id);
    }
}
