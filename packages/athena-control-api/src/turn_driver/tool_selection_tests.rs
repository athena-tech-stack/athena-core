use super::*;

pub(super) fn context_inputs() -> turns::TurnContextInputs {
    turns::TurnContextInputs {
        thinking: None,
        actor: turns::TurnContextActor {
            session_id: Uuid::new_v4(),
            transcript_id: Uuid::new_v4(),
            user_id: Uuid::new_v4(),
            display_name: None,
        },
        attachment_pins: Vec::new(),
        transcript_items: Vec::new(),
        compacted_ingress: None,
        latest_summary: None,
        provider_state: None,
        attachment_payloads: Vec::new(),
        process_session_payloads: Vec::new(),
        authoring_compute_endpoints: Vec::new(),
        connected_compute_endpoint_count: 0,
        model_route_id: Uuid::new_v4(),
        approval_mode: "skip".into(),
        session_title: "sampled selection".into(),
        session_user_settings: Default::default(),
        context_generation: 1,
    }
}

fn assert_assignment_matches_admission(step: &ResolvedAgentStep) {
    use prost::Message;
    let assignment =
        worker_pb::TurnContextInputs::decode(step.context_inputs.encode_to_vec().as_slice())
            .expect("actual assignment wire");
    let catalog = session_tool_catalog_records();
    let selected = assignment
        .selected_tools
        .iter()
        .map(|identity| {
            let record = catalog
                .iter()
                .find(|record| record.tool_id == identity.tool_id)
                .unwrap();
            assert_eq!(record.revision, identity.revision);
            (record.name.clone(), identity.revision.clone())
        })
        .collect::<std::collections::BTreeMap<_, _>>();
    assert_eq!(selected.len(), assignment.selected_tools.len());
    assert_eq!(selected, step.visible_tool_revisions);
    let ordered_ids = catalog
        .into_iter()
        .filter(|record| selected.contains_key(&record.name))
        .map(|record| record.tool_id)
        .collect::<Vec<_>>();
    assert_eq!(
        ordered_ids,
        assignment
            .selected_tools
            .iter()
            .map(|identity| identity.tool_id.clone())
            .collect::<Vec<_>>()
    );
}

#[test]
fn assignment_and_admission_share_one_immutable_selection() {
    let record = session_tool_record("athena_run_control").unwrap();
    let mut inputs = context_inputs();
    let original = resolved_agent_step(inputs.clone()).unwrap();
    assert_assignment_matches_admission(&original);
    assert!(!original.visible_tool_revisions.contains_key(&record.name));
    inputs.transcript_items.push(turns::TurnContextTranscriptItem {
        seq: 1,
        kind: "tool_result".into(),
        role: "user".into(),
        turn_id: "search-turn".into(),
        payload: json!({
            "name": "tool_search", "is_error": false,
            "content": "display prose cannot activate a tool",
            "response_payload": {
                "query": "x".repeat(16_000),
                "activated_tools": [{"tool_id": record.tool_id, "name": record.name, "revision": record.revision}]
            }
        }),
    });
    let subsequent = resolved_agent_step(inputs.clone()).unwrap();
    assert_assignment_matches_admission(&subsequent);
    assert!(subsequent.visible_tool_revisions.contains_key(&record.name));
    assert!(
        !original.visible_tool_revisions.contains_key(&record.name),
        "discovery cannot change an earlier sample"
    );

    inputs.latest_summary = Some(
        json!({"active_tools": [{"tool_id": record.tool_id, "name": record.name, "revision": record.revision}]}),
    );
    inputs.transcript_items.clear();
    let reloaded = resolved_agent_step(inputs.clone()).unwrap();
    assert_assignment_matches_admission(&reloaded);
    assert_eq!(
        reloaded.context_inputs.selected_tools,
        subsequent.context_inputs.selected_tools
    );
    inputs.latest_summary.as_mut().unwrap()["active_tools"][0]["revision"] = json!("sha256:stale");
    let stale = resolved_agent_step(inputs).unwrap();
    assert_eq!(
        stale.context_inputs.selected_tools,
        original.context_inputs.selected_tools
    );
}

#[test]
fn untrusted_display_text_and_failed_search_results_do_not_activate_tools() {
    let record = session_tool_record("athena_run_control").unwrap();
    for (kind, name, is_error, canonical_payload) in [
        ("tool_result", "tool_search", false, false),
        ("tool_result", "tool_search", true, true),
        ("tool_result", "exec_command", false, true),
        ("user_message", "tool_search", false, true),
    ] {
        let activation = json!({"activated_tools": [{"tool_id": record.tool_id, "name": record.name, "revision": record.revision}]});
        let mut inputs = context_inputs();
        inputs.transcript_items.push(turns::TurnContextTranscriptItem {
            seq: 1, kind: kind.into(), role: "user".into(), turn_id: "search-turn".into(),
            payload: json!({"name": name, "is_error": is_error, "content": activation.to_string(),
                "response_payload": if canonical_payload { activation } else { Value::Null }}),
        });
        let step = resolved_agent_step(inputs).unwrap();
        assert_assignment_matches_admission(&step);
        assert!(!step.visible_tool_revisions.contains_key(&record.name));
    }
}
