use super::*;

#[test]
fn archive_idempotency_record_contains_only_session_lifecycle_state() {
    let outcome = ArchiveSessionOutcome {
        session_id: Uuid::new_v4(),
        visible: false,
        open_transcript_ids: vec![Uuid::new_v4()],
        idempotent_replay: false,
    };

    let recorded = serde_json::to_value(&outcome).expect("archive outcome serialization");
    assert_eq!(recorded.as_object().expect("object").len(), 4);
    let replay: ArchiveSessionOutcome =
        serde_json::from_value(recorded).expect("archive outcome replay");
    assert_eq!(replay, outcome);
}
