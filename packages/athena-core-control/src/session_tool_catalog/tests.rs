use super::*;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

#[test]
fn repository_tools_require_semantic_identity_and_explicit_head_source() {
    for source in ["published", "origin"] {
        let input = json!({"action":"branches", "lab_id":RUN_ID,
            "canonical_ref":"github.com/acme/training", "source":source});
        let meta = validate_and_classify_tool(ToolSurface::Mcp, "athena_repo", &input).unwrap();
        assert_eq!(meta.mutation_tier, ToolMutationTier::ReadOnly);
        let mut invalid = input.clone();
        invalid.as_object_mut().unwrap().remove("source");
        assert!(validate_and_classify_tool(ToolSurface::Mcp, "athena_repo", &invalid).is_err());
        invalid["workspace_id"] = json!(RUN_ID);
        assert!(validate_and_classify_tool(ToolSurface::Mcp, "athena_repo", &invalid).is_err());
    }
    assert!(validate_and_classify_tool(
        ToolSurface::Mcp,
        "athena_session_repo",
        &json!({"action":"branches", "workspace_id":RUN_ID})
    )
    .is_err());
    let input = json!({"action":"create_branch", "lab_id":RUN_ID,
        "canonical_ref":"github.com/acme/training", "name":"candidate", "from_commit":"a".repeat(40), "idempotency_key":"branch-1"});
    let meta = validate_and_classify_tool(ToolSurface::Mcp, "athena_repo", &input).unwrap();
    assert_eq!(meta.mutation_tier, ToolMutationTier::Mutating);
    for field in ["idempotency_key", "from_commit", "name"] {
        let mut invalid = input.clone();
        invalid.as_object_mut().unwrap().remove(field);
        assert!(validate_and_classify_tool(ToolSurface::Mcp, "athena_repo", &invalid).is_err());
    }
}

#[test]
fn session_preparation_is_an_explicit_bounded_mutation() {
    for input in [
        json!({"action":"prepare", "session_id":RUN_ID}),
        json!({"action":"prepare", "session_id":RUN_ID, "timeout_s":120}),
    ] {
        let meta = validate_and_classify_tool(ToolSurface::Mcp, "athena_session", &input)
            .expect("explicit preparation");
        assert_eq!(meta.mutation_tier, ToolMutationTier::Mutating);
        assert_eq!(meta.concurrency, ToolConcurrency::Serial);
    }
    for input in [
        json!({"action":"prepare", "session_id":RUN_ID, "timeout_s":0}),
        json!({"action":"prepare", "session_id":RUN_ID, "timeout_s":14401}),
        json!({"action":"get", "session_id":RUN_ID, "timeout_s":60}),
        json!({"action":"create", "lab_id":RUN_ID, "repos":[], "idempotency_key":"key", "prepare":true}),
    ] {
        assert!(validate_and_classify_tool(ToolSurface::Mcp, "athena_session", &input).is_err());
    }
}

#[test]
fn compute_pool_actions_share_scope_validation_and_bounded_read_contracts() {
    for (input, tier) in [
        (
            json!({"action":"list", "limit":100}),
            ToolMutationTier::ReadOnly,
        ),
        (
            json!({"action":"get", "compute_pool_id":RUN_ID, "path":"/pool/metadata"}),
            ToolMutationTier::ReadOnly,
        ),
        (
            json!({"action":"create", "scope":"personal", "name":"research"}),
            ToolMutationTier::Mutating,
        ),
        (
            json!({"action":"update", "compute_pool_id":RUN_ID, "metadata":{}}),
            ToolMutationTier::Mutating,
        ),
        (
            json!({"action":"delete", "compute_pool_id":RUN_ID}),
            ToolMutationTier::Destructive,
        ),
    ] {
        let internal = validate_and_classify_session_tool("athena_compute_pool", &input).unwrap();
        assert_eq!(internal.mutation_tier, tier);
        for scope in ["lab_id", "session_id"] {
            let mut external = input.clone();
            external[scope] = json!(RUN_ID);
            let meta =
                validate_and_classify_tool(ToolSurface::Mcp, "athena_compute_pool", &external)
                    .unwrap();
            assert_eq!(meta.mutation_tier, tier);
            assert_eq!(meta.concurrency, internal.concurrency);
        }
        assert!(
            validate_and_classify_tool(ToolSurface::Mcp, "athena_compute_pool", &input).is_err()
        );
    }
    for invalid in [
        json!({"action":"list", "limit":101}),
        json!({"action":"get", "compute_pool_id":"bad-id"}),
        json!({"action":"get", "compute_pool_id":RUN_ID, "read_mode":"text", "offset":1}),
        json!({"action":"create", "scope":"team", "name":"bad"}),
        json!({"action":"create", "scope":"lab", "name":"bad", "metadata":[]}),
        json!({"action":"create", "scope":"lab", "name":"bad", "path":"/missing"}),
        json!({"action":"update", "compute_pool_id":RUN_ID, "name":"rename", "metadata":{}}),
        json!({"action":"delete", "compute_pool_id":RUN_ID, "force":true}),
    ] {
        assert!(
            validate_and_classify_session_tool("athena_compute_pool", &invalid).is_err(),
            "{invalid}"
        );
    }
    for action in ["create", "update", "delete"] {
        validate_session_tool_output(
            "athena_compute_pool",
            &json!({"action":action, "compute_pool_id":RUN_ID}),
        )
        .unwrap();
    }
    validate_tool_inspection_document("athena_compute_pool", "list", &json!([])).unwrap();
    assert!(validate_tool_inspection_document(
        "athena_compute_pool",
        "list",
        &json!([{"id":RUN_ID}])
    )
    .is_err());
}

#[test]
fn model_administration_is_external_only_and_uses_shared_validation() {
    let input = json!({
        "action": "create",
        "team_id": RUN_ID,
        "model": {
            "model_key": "custom-model", "label": "Custom model",
            "context_window_tokens": 100000, "auto_compact_input_tokens": 80000
        }
    });
    let meta = validate_and_classify_tool(ToolSurface::Mcp, "athena_model", &input).unwrap();
    assert_eq!(meta.mutation_tier, ToolMutationTier::Mutating);
    assert!(validate_and_classify_session_tool("athena_model", &input).is_err());
    assert!(!session_tool_catalog_names().contains(&"athena_model"));
    let mut malformed = input.clone();
    malformed["model"]["unexpected"] = json!(true);
    assert!(validate_and_classify_tool(ToolSurface::Mcp, "athena_model", &malformed).is_err());
    let update_with_creation_fields = json!({
        "action": "update", "team_id": RUN_ID, "model_id": RUN_ID,
        "model": input["model"]
    });
    assert!(validate_and_classify_tool(
        ToolSurface::Mcp,
        "athena_model",
        &update_with_creation_fields
    )
    .is_err());
    for name in ["athena_model", "athena_model_connection"] {
        let meta = validate_and_classify_tool(
            ToolSurface::Mcp,
            name,
            &json!({"action": "list", "team_id": RUN_ID}),
        )
        .unwrap();
        assert_eq!(meta.mutation_tier, ToolMutationTier::ReadOnly);
        assert_eq!(meta.concurrency, ToolConcurrency::ParallelSafe);
    }
    validate_session_tool_output("athena_model", &json!({"models": []})).unwrap();
    validate_session_tool_output("athena_model_connection", &json!({"connections": []})).unwrap();
}

#[test]
fn compute_management_is_external_only_and_inspection_uses_shared_read_rules() {
    for (name, input, tier) in [
        (
            "athena_compute_identity",
            json!({"action":"list", "lab_id":RUN_ID}),
            ToolMutationTier::ReadOnly,
        ),
        (
            "athena_compute_identity",
            json!({"action":"create", "lab_id":RUN_ID,
            "compute_pool_id":RUN_ID, "daemon_enabled":true}),
            ToolMutationTier::Mutating,
        ),
        (
            "athena_session",
            json!({"action":"set_authoring_pool", "session_id":RUN_ID,
            "authoring_compute_pool_id":null, "expected_version":0}),
            ToolMutationTier::Mutating,
        ),
    ] {
        let meta = validate_and_classify_tool(ToolSurface::Mcp, name, &input).unwrap();
        assert_eq!(meta.mutation_tier, tier);
        assert!(validate_and_classify_session_tool(name, &input).is_err());
    }
    let input = json!({"action":"summary", "path":"/waiting_runs", "offset":20, "limit":10});
    validate_and_classify_session_tool("athena_compute", &input).unwrap();
    let mut invalid = input.clone();
    invalid["offset"] = json!(-1);
    assert!(validate_and_classify_session_tool("athena_compute", &invalid).is_err());
    invalid = input;
    invalid["unexpected"] = json!(true);
    assert!(validate_and_classify_session_tool("athena_compute", &invalid).is_err());
}

#[test]
fn external_compute_scope_matches_each_action() {
    for action in ["summary", "daemons"] {
        validate_and_classify_session_tool("athena_compute", &json!({"action": action})).unwrap();
    }

    for input in [
        json!({"action": "summary", "lab_id": RUN_ID}),
        json!({"action": "summary", "session_id": RUN_ID}),
        json!({"action": "daemons", "session_id": RUN_ID}),
    ] {
        validate_and_classify_tool(ToolSurface::Mcp, "athena_compute", &input).unwrap();
    }

    for input in [
        json!({"action": "summary"}),
        json!({"action": "summary", "lab_id": RUN_ID, "session_id": RUN_ID}),
        json!({"action": "daemons", "lab_id": RUN_ID}),
        json!({"action": "daemons", "lab_id": RUN_ID, "session_id": RUN_ID}),
    ] {
        assert!(validate_and_classify_tool(ToolSurface::Mcp, "athena_compute", &input).is_err());
    }
}

const RUN_ID: &str = "11111111-2222-3333-4444-555555555555";

#[test]
fn image_tools_share_scanner_and_published_block_selectors_on_both_surfaces() {
    for tool in ["athena_list_image_specs", "athena_image_build"] {
        let source_id = format!("attachment:{RUN_ID}");
        for target in [
            json!({"source_id":source_id, "scanner":"python"}),
            json!({"repo_url":"github.com/example/repo", "branch_name":"main", "block_key":"blocks.py:train"}),
            json!({"repo_url":"github.com/example/repo", "commit_sha":"a".repeat(40), "block_key":"blocks.py:train"}),
        ] {
            let mut target = target;
            if tool == "athena_image_build" {
                target["action"] = json!("start");
                target["image_uri"] = json!("registry.test/team/image:latest");
                target["timeout_seconds"] = json!(3600);
            }
            let meta = validate_and_classify_session_tool(tool, &target).unwrap();
            assert_eq!(meta.dispatch_target, ToolDispatchTarget::DiscoverySource);
            let mut external = target.clone();
            let scope = if target.get("source_id").is_some() {
                "session_id"
            } else {
                "lab_id"
            };
            external[scope] = json!(RUN_ID);
            validate_and_classify_tool(ToolSurface::Mcp, tool, &external).unwrap();
        }
        for target in [
            json!({"source_id":source_id, "workflow_key":"workflow.py:train"}),
            json!({"source_id":source_id, "block_key":"blocks.py:train"}),
            json!({"repo_url":"github.com/example/repo", "commit_sha":"a".repeat(40), "scanner":"python"}),
            json!({"repo_url":"github.com/example/repo", "branch_name":"main", "commit_sha":"a".repeat(40), "block_key":"blocks.py:train"}),
            json!({"source_id":source_id, "scanner":"python", "repo_url":"github.com/example/repo"}),
        ] {
            let mut target = target;
            if tool == "athena_image_build" {
                target["action"] = json!("start");
                target["image_uri"] = json!("registry.test/team/image:latest");
            }
            assert!(
                validate_and_classify_session_tool(tool, &target).is_err(),
                "{target}"
            );
        }
    }
}

#[test]
fn embedded_catalog_has_a_release_identity() {
    assert_eq!(session_tool_catalog_hash().len(), 64);
    let mut digest = Sha256::new();
    digest.update(SESSION_TOOL_CATALOG_JSON.as_bytes());
    digest.update([0]);
    digest.update(SESSION_TOOL_OUTPUT_SCHEMAS_JSON.as_bytes());
    digest.update([0]);
    digest.update(SESSION_CONTEXT_PRESSURE_JSON.as_bytes());
    assert_eq!(
        session_tool_catalog_hash(),
        format!("{:x}", digest.finalize())
    );
    assert!(!catalog().tools.is_empty());
    assert!(catalog()
        .tools
        .iter()
        .all(|tool| { !tool.input_schema.to_string().contains("\"$fragment\"") }));
    assert!(catalog()
        .tools
        .iter()
        .all(|tool| tool.output_schema.is_object()));
}

#[test]
fn generated_context_pressure_uses_one_four_byte_policy() {
    assert_eq!(session_context_bytes_per_estimated_token(), 4);
    assert_eq!(estimated_session_context_tokens(0), 0);
    assert_eq!(estimated_session_context_tokens(1), 1);
    assert_eq!(estimated_session_context_tokens(4), 1);
    assert_eq!(estimated_session_context_tokens(5), 2);
}

#[test]
fn generated_context_pressure_adds_only_exact_deferred_revisions() {
    let stable = visible_session_tool_revisions(std::iter::empty());
    let base = session_context_static_bytes(&stable);
    assert!(base > 0);

    let deferred = catalog()
        .tools
        .iter()
        .find(|tool| tool.exposure == ToolExposure::Deferred)
        .expect("deferred tool");
    let activation = json!({
        "active_tools": [{
            "tool_id": deferred.tool_id,
            "name": deferred.name,
            "revision": deferred.revision,
        }],
    });
    let active = visible_session_tool_revisions([&activation]);
    assert!(session_context_static_bytes(&active) > base);

    let stale = json!({
        "active_tools": [{
            "tool_id": deferred.tool_id,
            "name": deferred.name,
            "revision": "sha256:stale",
        }],
    });
    assert_eq!(
        session_context_static_bytes(&visible_session_tool_revisions([&stale])),
        base
    );
}

#[test]
fn every_tool_has_one_successful_output_contract_case() {
    let viewer_actions: Vec<_> = crate::LabRole::Viewer
        .actions()
        .iter()
        .map(|action| action.id())
        .collect();
    let process_output = json!({
        "process_session_id": RUN_ID,
        "phase": "exited",
        "running": false,
        "exit_code": 0,
        "tty": false,
        "output": "done",
        "output_truncation": {
            "strategy": "head_tail",
            "collection_cap_bytes": 1,
            "collection_original_bytes": 4,
            "collection_omitted_bytes": 0,
            "collection_truncated": false,
            "model_cap_bytes": 1,
            "model_original_bytes": 4,
            "model_omitted_bytes": 0,
            "model_truncated": false,
        }
    });
    let run_control = json!({
        "run_id": RUN_ID,
        "run_number": 1,
        "status": "running",
        "launch_source": {},
    });
    let attachment = json!({
        "attachment_id": RUN_ID,
        "authoring_context_id": RUN_ID,
        "selection_version": 1,
        "repo_id": "example/repo",
        "branch_name": "main",
        "head_sha": "0123456789abcdef",
        "published_head_sha": null,
        "is_dirty": false,
        "state": "unpublished",
        "materialization_binding_id": RUN_ID,
        "host_compute_endpoint_id": RUN_ID,
        "connection_generation": 1,
        "target_kind": "managed_worktree",
        "worktree_path": "/workspace/repo",
    });
    let profile = json!({
        "id": RUN_ID,
        "lab_id": RUN_ID,
        "name": "default",
        "document": {},
        "yaml": "profiles: []\n",
        "created_at": "2026-08-31T12:00:00Z",
    });
    let image_build = json!({
        "image_build_id": RUN_ID,
        "lab_id": RUN_ID,
        "repo_url": "https://example.test/repo.git",
        "commit_sha": "0123456789abcdef",
        "is_dirty": false,
        "image_spec_hash": "sha256:spec",
        "fingerprint_mode": "commit",
        "image_fingerprint": "0123456789abcdef",
        "platform": "linux/amd64",
        "image_spec": {},
        "image_uri": null,
        "status": "running",
        "created_by": RUN_ID,
        "image_digest": null,
        "image_ref": null,
        "log_summary": null,
        "error_message": null,
        "created_at": "2026-08-31T12:00:00Z",
        "started_at": "2026-08-31T12:00:00Z",
        "completed_at": null,
    });
    let gate = json!({
        "id": RUN_ID, "runId": RUN_ID, "source":"GATE_SOURCE_RUNTIME",
        "definition": {"name":"review", "predicate":{"runStatus":{"status":"RUN_STATUS_FAILED"}},
            "actions":[{"pause":{}}], "budget":{"remaining":"1"}},
        "activeFromSequence":"1", "createdAt":"2026-08-31T12:00:00Z", "updatedAt":"2026-08-31T12:00:00Z",
        "predicateSummary":"run failed", "predicateDisplay":{"label":"Run", "detail":"failed", "children":[]},
    });

    let cases = BTreeMap::from([
        ("athena_note", json!({"notes":[],"next_cursor":null})),
        (
            "athena_link",
            json!({"lab_id":RUN_ID,"target":{"type":"note","id":RUN_ID},"url":format!("https://athena.example/app/labs/{RUN_ID}/open/note/{RUN_ID}"),"status":"available","label":"Note","session_id":null,"run_id":null,"node_id":null,"attachment_id":null}),
        ),
        ("exec_command", process_output.clone()),
        ("write_stdin", process_output),
        (
            "apply_patch",
            json!("Applied patch to files:\nupdate src/lib.rs"),
        ),
        (
            "athena_web",
            json!({
                "route_used": "server",
                "provider": "exa",
                "query": "Athena",
                "search_type": "auto",
                "request_id": null,
                "result_count": 0,
                "results": [],
                "cost_dollars": null,
                "output": null,
            }),
        ),
        (
            "tool_search",
            json!({
                "query": "run",
                "activated_tools": [],
                "activation_scope": "agent",
                "activation_effect": "next_model_sample",
            }),
        ),
        (
            "request_user_input",
            json!({"request_id": RUN_ID, "summary": "Choose", "waiting_for_user": true}),
        ),
        ("athena_skill", json!({"skills": []})),
        (
            "athena_compute_pool",
            json!({"action":"create", "compute_pool_id":RUN_ID}),
        ),
        (
            "athena_inspector",
            json!({"inspectors": [], "next_offset": null}),
        ),
        (
            "current_time",
            json!({"current_time": "2026-08-31T12:00:00.000Z"}),
        ),
        ("sleep", json!({"status": "completed", "elapsed_ms": 1})),
        (
            "athena_get_discovery",
            json!({
                "source_id": format!("attachment:{RUN_ID}"),
                "view": "workflows", "path": "", "kind": "array", "data": [],
                "details": [], "offset": 0, "total": 0,
                "next_offset": null, "value_sha256": null,
            }),
        ),
        (
            "athena_run_plan",
            json!({
                "workflow": {"source_id": format!("attachment:{RUN_ID}"), "workflow_key": "main.py:main"},
                "view": "nodes", "path": "", "kind": "array", "data": [],
                "details": [], "offset": 0, "total": 0,
                "next_offset": null, "value_sha256": null,
            }),
        ),
        (
            "athena_run_get",
            json!({"runs": [], "total": 0, "has_more": false, "next_offset": null}),
        ),
        ("athena_attachment_git", attachment),
        (
            "athena_place_session_attachment",
            json!({
                "attachment_id": RUN_ID,
                "authoring_context_id": RUN_ID,
                "routed_selection_version": 1,
                "repo_id": "example/repo",
                "branch_name": "main",
                "published_head_sha": null,
                "placement_status": "placed",
                "placement_strategy": "portable",
                "materialization_binding_id": RUN_ID,
                "host_compute_endpoint_id": RUN_ID,
                "connection_generation": 1,
                "target_kind": "managed_worktree",
                "worktree_path": "/workspace/repo",
            }),
        ),
        (
            "athena_compute",
            json!({"lab_id": RUN_ID, "view": "summary", "path": "", "kind": "object", "data": {}, "details": [], "offset": 0, "total": 0, "next_offset": null, "value_sha256": null}),
        ),
        ("athena_credential", json!({"credentials": [], "total": 0})),
        ("athena_list_model_routes", json!({"routes": []})),
        ("athena_run_profile", json!({"profiles": []})),
        ("athena_run_profile", profile.clone()),
        ("athena_run_profile", profile),
        (
            "athena_run_profile",
            json!({"deleted": true, "profile_id": RUN_ID}),
        ),
        ("athena_run_control", run_control),
        ("athena_list_image_specs", json!({"image_specs": []})),
        (
            "athena_image_build",
            json!({"image_build": image_build.clone()}),
        ),
        (
            "athena_image_build",
            json!({"image_build": image_build, "cancellation_requested": true}),
        ),
        (
            "athena_publish_commit",
            json!({
                "repo_url": "github.com/athena/example",
                "commit_sha": "0123456789abcdef0123456789abcdef01234567",
                "already_published": false,
                "code_bundle_uploaded": false,
            }),
        ),
        (
            "athena_code_bundle",
            json!({
                "status": "uploaded",
                "repo_url": "github.com/athena/example",
                "commit_sha": "0123456789abcdef0123456789abcdef01234567",
                "content_hash": "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
                "size_bytes": 1024,
            }),
        ),
        (
            "athena_node_control",
            json!({"run_id": RUN_ID, "killed_nodes": ["node-a"]}),
        ),
        (
            "athena_artifact",
            json!({"artifacts": [], "total": 0, "has_more": false}),
        ),
        (
            "athena_observe",
            json!({
                "events": [],
                "total": null,
                "has_more": false,
                "next_cursor": null,
                "run_ids": [],
            }),
        ),
        (
            "athena_gate_get",
            json!({"gates": [], "total": "0", "hasMore": false}),
        ),
        ("athena_people", json!({"people": [], "next_offset": null})),
        (
            "athena_assignable_roles",
            json!({
                "caller_role_name": "editor",
                "caller_role": {"kind": "built_in", "role": "editor"},
                "roles": [
                    {
                        "role": {"kind": "built_in", "role": "viewer"},
                        "name": "viewer",
                        "actions": viewer_actions,
                        "action_count": viewer_actions.len(),
                        "assignable": true
                    }
                ]
            }),
        ),
        ("athena_create_gate", gate.clone()),
        ("athena_gate_control", gate),
        (
            "athena_python",
            json!({
                "stdout": "hello\n",
                "stderr": "",
                "result": "42",
                "error": null,
                "display_outputs_truncated": false,
                "waited_turns": [
                    {
                        "receipt_id": RUN_ID,
                        "agent_id": RUN_ID,
                        "session_id": RUN_ID,
                        "turn_id": null,
                        "outcome": "failed",
                        "final_text": null,
                        "failure": {
                            "kind": "internal",
                            "code": "child_failed",
                            "message": "child failed",
                            "retryable": false,
                            "certainty": "known"
                        }
                    }
                ]
            }),
        ),
    ]);
    let catalog_names = session_tool_catalog_names()
        .into_iter()
        .collect::<BTreeSet<_>>();
    let case_names = cases.keys().copied().collect::<BTreeSet<_>>();
    assert_eq!(case_names, catalog_names);
    let placement = &cases["athena_place_session_attachment"];
    for strategy in ["reuse_existing", "portable", "published_head", "adopt"] {
        let mut output = placement.clone();
        output["placement_strategy"] = json!(strategy);
        validate_session_tool_output("athena_place_session_attachment", &output)
            .unwrap_or_else(|error| panic!("placement strategy {strategy} rejected: {error}"));
    }
    let mut invalid_placement = placement.clone();
    invalid_placement["placement_strategy"] = json!("unknown_strategy");
    assert!(
        validate_session_tool_output("athena_place_session_attachment", &invalid_placement)
            .is_err()
    );
    for (tool_name, output) in cases {
        validate_session_tool_output(tool_name, &output)
            .unwrap_or_else(|error| panic!("{tool_name} output contract case failed: {error}"));
    }
    validate_session_tool_output(
        "athena_assignable_roles",
        &json!({
            "caller_role_name": "Effective (unnamed)",
            "caller_role": null,
            "roles": []
        }),
    )
    .expect("unnamed effective caller role must be nullable");
}

#[test]
fn consolidated_gate_output_contracts_accept_each_result_shape() {
    validate_session_tool_output("athena_gate_get", &json!({"firings": [], "hasMore": false}))
        .expect("gate firing page");
    validate_session_tool_output(
        "athena_gate_control",
        &json!({"retired": true, "gate_id": RUN_ID, "retired_from_sequence": "2"}),
    )
    .expect("gate retirement result");
}

#[test]
fn apply_patch_output_is_nonempty_model_text() {
    validate_session_tool_output(
        "apply_patch",
        &json!("Applied patch to files:\nupdate src/lib.rs"),
    )
    .expect("nonempty patch summary");
    assert!(validate_session_tool_output("apply_patch", &json!("")).is_err());
    assert!(
        validate_session_tool_output("apply_patch", &json!({"operation": "apply_patch"})).is_err()
    );
}

#[test]
fn deferred_visibility_requires_an_exact_activation_record() {
    let deferred = catalog()
        .tools
        .iter()
        .find(|tool| tool.exposure == ToolExposure::Deferred)
        .expect("deferred tool");
    let accepted = json!({
        "activated_tools": [{
            "tool_id": deferred.tool_id,
            "name": deferred.name,
            "revision": deferred.revision,
        }]
    });
    let visible = visible_session_tool_revisions([&accepted]);
    assert_eq!(visible.get(&deferred.name), Some(&deferred.revision));

    let stale = json!({
        "activated_tools": [{
            "tool_id": deferred.tool_id,
            "name": deferred.name,
            "revision": "sha256:stale",
        }]
    });
    assert!(!visible_session_tool_revisions([&stale]).contains_key(&deferred.name));
}

#[test]
fn fragment_references_expand_recursively_and_fail_closed() {
    let fragments = BTreeMap::from([
        (
            "leaf".to_string(),
            json!({"type": "string", "const": "canonical"}),
        ),
        (
            "wrapper".to_string(),
            json!({"properties": {"kind": {"$fragment": "leaf"}}}),
        ),
    ]);
    assert_eq!(
        expand_fragment_node(
            &json!({"$fragment": "wrapper"}),
            &fragments,
            "$",
            &mut Vec::new(),
            &mut BTreeSet::new(),
        )
        .expect("valid recursive fragments"),
        json!({
            "properties": {
                "kind": {"type": "string", "const": "canonical"}
            }
        })
    );

    assert!(expand_fragment_node(
        &json!({"$fragment": "missing"}),
        &fragments,
        "$",
        &mut Vec::new(),
        &mut BTreeSet::new(),
    )
    .is_err());
    assert!(expand_fragment_node(
        &json!({"$fragment": "leaf", "description": "ambiguous"}),
        &fragments,
        "$",
        &mut Vec::new(),
        &mut BTreeSet::new(),
    )
    .is_err());

    let cyclic = BTreeMap::from([
        ("first".to_string(), json!({"$fragment": "second"})),
        ("second".to_string(), json!({"$fragment": "first"})),
    ]);
    assert!(expand_fragment_node(
        &json!({"$fragment": "first"}),
        &cyclic,
        "$",
        &mut Vec::new(),
        &mut BTreeSet::new(),
    )
    .is_err());
}

#[test]
fn stable_and_deferred_surfaces_are_explicit_and_revisioned() {
    let stable = stable_session_tool_records();
    assert_eq!(
        stable
            .iter()
            .map(|tool| tool.name.as_str())
            .collect::<Vec<_>>(),
        [
            "exec_command",
            "write_stdin",
            "athena_python",
            "apply_patch",
            "athena_web",
            "tool_search",
            "request_user_input",
            "athena_skill",
            "current_time",
            "sleep",
            "athena_get_discovery",
            "athena_run_plan",
            "athena_people",
            "athena_run_get",
            "athena_note",
            "athena_link",
        ]
    );
    assert!(session_tool_catalog_records()
        .iter()
        .all(|tool| tool.revision.starts_with("sha256:") && tool.revision.len() == 71));
    assert_eq!(
        session_tool_record("athena_run_control")
            .expect("deferred tool")
            .exposure,
        ToolExposure::Deferred
    );
    let matches = search_deferred_session_tools("inspect failed run", 8);
    assert!(!matches.is_empty());
    assert!(matches.iter().all(|tool| !tool.name.is_empty()));
    let model_routes = search_deferred_session_tools("available Agent model connections", 8);
    assert!(model_routes
        .iter()
        .any(|tool| tool.name == "athena_list_model_routes"));
    let gate_matches = search_deferred_session_tools("gate", 5)
        .into_iter()
        .map(|tool| tool.name)
        .collect::<std::collections::BTreeSet<_>>();
    for expected in [
        "athena_gate_get",
        "athena_create_gate",
        "athena_gate_control",
    ] {
        assert!(
            gate_matches.contains(expected),
            "{expected} was not discoverable in the default five gate results"
        );
    }
    let names = session_tool_catalog_names();
    for retired in [
        "athena_list_skills",
        "athena_load_skill",
        "athena_preview_run",
        "athena_get_run",
        "athena_kill_run",
        "athena_query_events",
    ] {
        assert!(
            !names.contains(&retired),
            "retired public tool survived: {retired}"
        );
    }
}

#[test]
fn clock_tools_have_canonical_read_only_scheduling() {
    let current_time =
        validate_and_classify_session_tool("current_time", &json!({})).expect("current_time input");
    assert_eq!(current_time.mutation_tier, ToolMutationTier::ReadOnly);
    assert_eq!(current_time.concurrency, ToolConcurrency::ParallelSafe);
    assert_eq!(
        current_time.executor_surface,
        ToolExecutorSurface::SessionServer
    );
    assert_eq!(current_time.dispatch_target, ToolDispatchTarget::None);

    let sleep = validate_and_classify_session_tool("sleep", &json!({"duration_ms": 1}))
        .expect("sleep input");
    assert_eq!(sleep.mutation_tier, ToolMutationTier::ReadOnly);
    assert_eq!(sleep.concurrency, ToolConcurrency::Serial);
    assert_eq!(sleep.executor_surface, ToolExecutorSurface::SessionServer);
    assert_eq!(sleep.dispatch_target, ToolDispatchTarget::None);

    for invalid in [
        json!({"duration_ms": 0}),
        json!({"duration_ms": 43_200_001}),
        json!({"duration_ms": "1000"}),
        json!({}),
    ] {
        assert!(
            validate_and_classify_session_tool("sleep", &invalid).is_err(),
            "invalid sleep input was accepted: {invalid}"
        );
    }
}

#[test]
fn revisions_cover_visible_and_referenced_classification_semantics() {
    let descriptor = catalog()
        .tools
        .iter()
        .find(|tool| tool.name == "athena_run_get")
        .expect("stable read tool")
        .clone();
    let baseline = computed_tool_revision(&descriptor, &catalog().command_policy);

    let mut changed_description = descriptor.clone();
    changed_description.description.push_str(" changed");
    assert_ne!(
        computed_tool_revision(&changed_description, &catalog().command_policy),
        baseline
    );

    let mut changed_exposure = descriptor;
    changed_exposure.exposure = ToolExposure::Deferred;
    assert_ne!(
        computed_tool_revision(&changed_exposure, &catalog().command_policy),
        baseline
    );

    let exec = catalog()
        .tools
        .iter()
        .find(|tool| tool.name == "exec_command")
        .expect("command tool");
    let mut changed_policy = catalog().command_policy.clone();
    changed_policy
        .read_only_prefixes
        .push(vec!["custom-read".to_string()]);
    assert_ne!(
        computed_tool_revision(exec, &changed_policy),
        computed_tool_revision(exec, &catalog().command_policy)
    );
}

#[test]
fn action_projection_classifies_process_interactions_run_and_node_control() {
    for (action, expected_tier) in [
        ("poll", ToolMutationTier::ReadOnly),
        ("write", ToolMutationTier::Mutating),
        ("terminate", ToolMutationTier::Mutating),
    ] {
        let mut input = json!({
            "process_session_id": "11111111-2222-3333-4444-555555555555",
            "action": action,
        });
        if action == "write" {
            input["chars"] = json!("");
        }
        let meta = validate_and_classify_session_tool("write_stdin", &input)
            .expect("valid process interaction");
        assert_eq!(meta.mutation_tier, expected_tier);
        assert_eq!(meta.concurrency, ToolConcurrency::Serial);
    }
    let kill = validate_and_classify_session_tool(
        "athena_run_control",
        &json!({"action": "kill", "run_number": 7}),
    )
    .expect("run kill action");
    assert_eq!(kill.mutation_tier, ToolMutationTier::Destructive);

    for (action, expected_tier) in [
        ("release", ToolMutationTier::Mutating),
        ("kill", ToolMutationTier::Destructive),
    ] {
        let mut input = json!({"action": action, "run_number": 7, "node_ids": ["worker"]});
        if action == "release" {
            input["expected_review_ids"] = json!({"worker": RUN_ID});
        }
        let meta = validate_and_classify_session_tool("athena_node_control", &input)
            .expect("node-control action");
        assert_eq!(meta.mutation_tier, expected_tier);
        assert_eq!(meta.concurrency, ToolConcurrency::Serial);
    }

    for (action, expected_tier, input) in [
        (
            "list",
            ToolMutationTier::ReadOnly,
            json!({"action": "list"}),
        ),
        (
            "get",
            ToolMutationTier::ReadOnly,
            json!({"action": "get", "profile_id": "11111111-2222-3333-4444-555555555555"}),
        ),
        (
            "create",
            ToolMutationTier::Mutating,
            json!({"action": "create", "name": "default", "document": {}}),
        ),
        (
            "delete",
            ToolMutationTier::Destructive,
            json!({"action": "delete", "profile_id": "11111111-2222-3333-4444-555555555555"}),
        ),
    ] {
        let meta = validate_and_classify_session_tool("athena_run_profile", &input)
            .expect("Run Profile action");
        assert_eq!(meta.mutation_tier, expected_tier, "{action}");
    }
}

#[test]
fn unknown_tools_fail_closed() {
    assert_eq!(
        validate_and_classify_session_tool("unknown", &json!({})),
        Err(SessionToolInputError::UnknownTool("unknown".to_string()))
    );
}

#[test]
fn malformed_inputs_fail_before_classification() {
    assert_eq!(
        validate_and_classify_session_tool("exec_command", &json!({"cmd": 7}),),
        Err(SessionToolInputError::InvalidInput {
            tool_name: "exec_command".to_string(),
            message: "$.cmd must be string".to_string(),
        })
    );
    assert!(matches!(
        validate_and_classify_session_tool(
            "athena_gate_get",
            &json!({"action": "inspect", "run_id": RUN_ID, "gate_id": "not-a-uuid"}),
        ),
        Err(SessionToolInputError::InvalidInput { message, .. })
            if message == "$.gate_id must be a valid UUID"
    ));
}

#[test]
fn web_actions_require_their_own_inputs() {
    for input in [
        json!({"action": "search", "query": "Athena", "num_results": 3}),
        json!({"action": "open", "url": "https://example.com"}),
    ] {
        validate_and_classify_session_tool("athena_web", &input).expect("constructible web call");
    }
    for input in [
        json!({"action": "search"}),
        json!({"action": "search", "query": "Athena", "url": "https://example.com"}),
        json!({"action": "open"}),
        json!({"action": "open", "url": "https://example.com", "num_results": 3}),
    ] {
        assert!(validate_and_classify_session_tool("athena_web", &input).is_err());
    }
}

#[test]
fn user_input_schema_constructs_nonempty_questions() {
    validate_and_classify_session_tool(
        "request_user_input",
        &json!({"questions": [{
            "question": "Choose a target.",
            "options": [{"label": "Production"}],
            "multi_select": false,
            "allow_other": false,
            "secret": false,
        }]}),
    )
    .expect("constructible user input request");
    for input in [
        json!({"questions": []}),
        json!({"questions": [{
            "question": "   ",
            "multi_select": false,
            "allow_other": false,
            "secret": false,
        }]}),
        json!({"questions": [{
            "question": "Choose a target.",
            "options": [{"label": "   "}],
            "multi_select": false,
            "allow_other": false,
            "secret": false,
        }]}),
    ] {
        assert!(validate_and_classify_session_tool("request_user_input", &input).is_err());
    }
}

#[test]
fn run_list_uses_typed_statuses_and_uuid_ids() {
    validate_and_classify_session_tool(
        "athena_run_get",
        &json!({"action": "list", "statuses": ["running", "failed"]}),
    )
    .expect("typed status filter");
    for input in [
        json!({"action": "list", "status": "running"}),
        json!({"action": "list", "statuses": []}),
        json!({"action": "list", "statuses": ["unknown"]}),
        json!({"action": "list", "response_format": "markdown"}),
        json!({"action": "inspect", "run_id": "not-a-uuid"}),
    ] {
        assert!(validate_and_classify_session_tool("athena_run_get", &input).is_err());
    }
}

#[test]
fn credential_filters_are_provider_typed() {
    validate_and_classify_session_tool(
        "athena_credential",
        &json!({
            "action": "list",
            "credential_type": "provider",
            "provider_type": "gcs",
        }),
    )
    .expect("typed provider filter");
    for input in [
        json!({"action": "list", "provider_type": "gcs"}),
        json!({
            "action": "list",
            "credential_type": "secret",
            "provider_type": "gcs",
        }),
        json!({
            "action": "list",
            "credential_type": "provider",
            "provider_type": "unknown",
        }),
        json!({"action": "get", "credential_id": "not-a-uuid"}),
    ] {
        assert!(validate_and_classify_session_tool("athena_credential", &input).is_err());
    }
}

#[test]
fn uuid_backed_resource_ids_are_validated_at_the_catalog_boundary() {
    for (tool_name, input) in [
        (
            "athena_image_build",
            json!({"action": "get", "image_build_id": "not-a-uuid"}),
        ),
        (
            "athena_artifact",
            json!({"action": "get", "artifact_id": "not-a-uuid"}),
        ),
        (
            "athena_place_session_attachment",
            json!({
                "attachment_id": "not-a-uuid",
                "compute_endpoint_id": "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee",
                "strategy": "portable",
            }),
        ),
    ] {
        assert!(validate_and_classify_session_tool(tool_name, &input).is_err());
    }
}

#[test]
fn event_pages_accept_their_returned_cursor() {
    validate_and_classify_session_tool(
        "athena_observe",
        &json!({
            "action": "events",
            "run_numbers": [7],
            "event_type": "log",
            "cursor": "opaque-page-cursor",
        }),
    )
    .expect("cursor-paginated event query");
}

#[test]
fn run_selectors_require_exactly_one_identifier() {
    for input in [json!({}), json!({"run_id": RUN_ID, "run_number": 1})] {
        let mut input = input;
        input["action"] = json!("inspect");
        assert!(matches!(
            validate_and_classify_session_tool("athena_run_get", &input),
            Err(SessionToolInputError::InvalidInput { .. })
        ));
    }
    validate_and_classify_session_tool(
        "athena_run_get",
        &json!({"action": "inspect", "run_id": RUN_ID}),
    )
    .expect("run id selector is valid");
    validate_and_classify_session_tool(
        "athena_run_get",
        &json!({"action": "inspect", "run_number": 1}),
    )
    .expect("run number selector is valid");
    assert!(matches!(
        validate_and_classify_session_tool(
            "athena_run_get",
            &json!({"action": "inspect", "run_number": 1.0}),
        ),
        Err(SessionToolInputError::InvalidInput { message, .. })
            if message == "$.run_number must be integer"
    ));
}

#[test]
fn granular_run_inspection_admits_scoped_reads_and_rejects_retired_actions() {
    for input in [
        json!({"action": "inspect", "run_id": RUN_ID}),
        json!({"action": "inspect", "run_id": RUN_ID, "view": "graph", "path": "/edges", "offset": 25}),
        json!({"action": "inspect", "run_id": RUN_ID, "view": "nodes", "parent_attempt_id": RUN_ID, "attempt_status": "failed"}),
        json!({"action": "inspect", "run_id": RUN_ID, "view": "attempts", "node_id": "map[0]/work", "parent_attempt_id": RUN_ID}),
        json!({"action": "inspect", "run_id": RUN_ID, "view": "attempt", "attempt_id": RUN_ID, "read_mode": "text", "path": "/error_message", "offset": 10, "value_sha256": "a".repeat(64)}),
    ] {
        validate_and_classify_session_tool("athena_run_get", &input)
            .expect("scoped inspection input");
    }
    for input in [
        json!({"action": "state", "run_id": RUN_ID}),
        json!({"action": "debug", "run_id": RUN_ID}),
        json!({"action": "inspect", "run_id": RUN_ID, "parent_attempt_id": RUN_ID}),
        json!({"action": "inspect", "run_id": RUN_ID, "view": "attempt"}),
        json!({"action": "inspect", "run_id": RUN_ID, "view": "attempts"}),
        json!({"action": "inspect", "run_id": RUN_ID, "view": "profile", "attempt_id": RUN_ID}),
        json!({"action": "inspect", "run_id": RUN_ID, "read_mode": "text", "offset": 1}),
        json!({"action": "inspect", "run_id": RUN_ID, "read_mode": "text", "limit": 1}),
        json!({"action": "list", "view": "nodes"}),
    ] {
        assert!(
            validate_and_classify_session_tool("athena_run_get", &input).is_err(),
            "{input}"
        );
    }
}

#[test]
fn release_nodes_requires_a_non_empty_string_list() {
    let request = |node_ids: Value| {
        json!({
            "action": "release", "run_id": RUN_ID,
            "expected_review_ids": {"node-1": RUN_ID}, "node_ids": node_ids,
        })
    };
    validate_and_classify_session_tool("athena_node_control", &request(json!(["node-1"])))
        .expect("non-empty release set");
    for node_ids in [json!([]), json!(["node-1", 2])] {
        assert!(matches!(
            validate_and_classify_session_tool("athena_node_control", &request(node_ids)),
            Err(SessionToolInputError::InvalidInput { .. })
        ));
    }
}

#[test]
fn launch_schemas_accept_every_canonical_root_selector() {
    let run_profile = json!({
        "source": "inline",
        "document": {
            "execution": {
                "defaults": {
                    "placement": {"backends": {"backends": ["EXECUTION_BACKEND_PROCESS", "EXECUTION_BACKEND_KUBERNETES"]}}
                }
            }
        }
    });
    for workflow in [
        json!({
            "source_id": "attachment:11111111-2222-3333-4444-555555555555",
            "workflow_key": "pipelines/train.py:train",
        }),
        json!({
            "repo_url": "github.com/athena/pipelines",
            "branch_name": "main",
            "workflow_key": "pipelines/train.py:train",
        }),
        json!({
            "repo_url": "github.com/athena/pipelines",
            "commit_sha": "abc123",
            "workflow_key": "pipelines/train.py:train",
        }),
    ] {
        for action in ["preview", "create", "prepare_and_start"] {
            let valid = json!({
                "action": action,
                "workflow": workflow.clone(),
                "run_profile": run_profile.clone(),
            });
            let meta = validate_and_classify_session_tool("athena_run_plan", &valid)
                .expect("canonical launch input");
            assert_eq!(meta.dispatch_target, ToolDispatchTarget::WorkflowSource);
            assert_eq!(
                meta.mutation_tier,
                if action == "preview" {
                    ToolMutationTier::ReadOnly
                } else {
                    ToolMutationTier::Mutating
                }
            );
        }
    }
}

#[test]
fn run_creation_fields_are_excluded_from_preview() {
    let workflow = json!({
        "repo_url": "github.com/athena/pipelines",
        "commit_sha": "abc123",
        "workflow_key": "pipelines/train.py:train",
    });
    for field in ["name", "idempotency_key"] {
        let mut preview = json!({"action": "preview", "workflow": workflow});
        preview[field] = json!("launch-1");
        assert!(matches!(
            validate_and_classify_session_tool("athena_run_plan", &preview),
            Err(SessionToolInputError::InvalidInput { .. })
        ));
    }
    for action in ["create", "prepare_and_start"] {
        validate_and_classify_session_tool(
            "athena_run_plan",
            &json!({
                "action": action,
                "workflow": workflow,
                "name": "baseline",
                "idempotency_key": "launch-1",
            }),
        )
        .expect("creation fields belong to mutating launch actions");
    }
}

#[test]
fn external_run_plan_scope_follows_workflow_source() {
    let attachment = json!({
        "source_id": "attachment:11111111-2222-3333-4444-555555555555",
        "workflow_key": "pipelines/train.py:train",
    });
    let published = json!({
        "repo_url": "github.com/athena/pipelines",
        "commit_sha": "abc123",
        "workflow_key": "pipelines/train.py:train",
    });

    for input in [
        json!({"action": "preview", "session_id": RUN_ID, "workflow": attachment}),
        json!({"action": "preview", "session_id": RUN_ID, "workflow": published}),
        json!({"action": "preview", "lab_id": RUN_ID, "workflow": published}),
    ] {
        validate_and_classify_tool(ToolSurface::Mcp, "athena_run_plan", &input)
            .expect("canonical external Run scope");
    }

    for input in [
        json!({"action": "preview", "lab_id": RUN_ID, "workflow": attachment}),
        json!({"action": "preview", "workflow": published}),
        json!({
            "action": "preview",
            "lab_id": RUN_ID,
            "session_id": RUN_ID,
            "workflow": published,
        }),
    ] {
        assert!(
            validate_and_classify_tool(ToolSurface::Mcp, "athena_run_plan", &input).is_err(),
            "invalid external Run scope was accepted: {input}",
        );
    }
}

#[test]
fn only_prepare_and_start_accepts_an_explicit_bundle_upload() {
    for action in ["preview", "create", "prepare_and_start"] {
        for choice in [json!(true), json!(false), json!(null), json!("false")] {
            let mut input = json!({
                "action": action,
                "workflow": {"repo_url": "example.com/workflows", "branch_name": "main", "workflow_key": "train.py:train"},
                "upload_code_bundle": choice,
            });
            if action != "preview" {
                input["idempotency_key"] = json!("bundle-test");
            }
            let expected = action == "prepare_and_start" && choice.is_boolean();
            assert_eq!(
                validate_and_classify_session_tool("athena_run_plan", &input).is_ok(),
                expected,
                "Agent input {input}"
            );
            let mut external = input;
            external["lab_id"] = json!(RUN_ID);
            assert_eq!(
                validate_and_classify_tool(ToolSurface::Mcp, "athena_run_plan", &external).is_ok(),
                expected,
                "MCP input {external}"
            );
        }
    }
}

#[test]
fn launch_schema_accepts_the_canonical_inline_run_profile() {
    let valid = json!({
        "action": "preview",
        "workflow": {
            "source_id": "attachment:11111111-2222-3333-4444-555555555555",
            "workflow_key": "pipelines/train.py:train",
        },
        "run_profile": {
            "source": "inline",
            "document": {
                "execution": {
                    "defaults": {
                        "pool": {"scope": "COMPUTE_POOL_SCOPE_LAB", "name": "default"},
                        "placement": {"backends": {"backends": ["EXECUTION_BACKEND_PROCESS", "EXECUTION_BACKEND_KUBERNETES"]}}
                    },
                    "overrides": [
                        {"block": {"repoUrl": "example.test/repo", "blockKey": "train.py:train"}, "placement": {"priority": 7}},
                        {"node": r"sweep\[[0-9]+\]/train", "pool": {"scope": "COMPUTE_POOL_SCOPE_LAB", "name": "gpu"}}
                    ]
                }
            }
        }
    });
    validate_and_classify_session_tool("athena_run_plan", &valid).expect("canonical launch input");

    for execution in [
        json!({"nodes": {}}),
        json!({"blocks": [{"repo_url": "example.test/repo", "block_key": "train.py:train", "policy": {}}]}),
        json!({"blocks": [{"node": "train", "block_key": "train.py:train"}]}),
    ] {
        let mut invalid = valid.clone();
        invalid["run_profile"]["document"]["execution"] = execution.clone();
        assert!(validate_and_classify_session_tool("athena_run_plan", &invalid).is_err());
        assert!(validate_and_classify_session_tool(
            "athena_run_profile",
            &json!({
                "action": "create", "name": "invalid", "document": {"execution": execution}
            })
        )
        .is_err());
    }

    let mut invalid = valid.clone();
    invalid["run_profile"]["document"]["execution"]["defaults"]["pool"]["scope"] = json!("team");
    assert!(matches!(
        validate_and_classify_session_tool("athena_run_plan", &invalid),
        Err(SessionToolInputError::InvalidInput { .. })
    ));

    for bad_document in [
        json!({"revision": 2}),
        json!({"execution": {"revision": 3}}),
    ] {
        let mut bad = valid.clone();
        bad["run_profile"]["document"] = bad_document;
        assert!(
            validate_and_classify_session_tool("athena_run_plan", &bad).is_err(),
            "retired revision field must be rejected by schema: {bad}"
        );
    }
}

#[test]
fn create_run_profile_schema_describes_the_canonical_pool_reference() {
    let valid = json!({
        "action": "create",
        "name": "lab-default",
        "document": {
            "execution": {
                "defaults": {
                    "pool": {"scope": "COMPUTE_POOL_SCOPE_LAB", "name": "default"}
                }
            }
        }
    });
    validate_and_classify_session_tool("athena_run_profile", &valid)
        .expect("canonical Run Profile pool reference");

    let mut invalid = valid;
    invalid["document"]["execution"]["defaults"]["pool"]["scope"] = json!("unknown");
    assert!(matches!(
        validate_and_classify_session_tool("athena_run_profile", &invalid),
        Err(SessionToolInputError::InvalidInput { .. })
    ));
}

#[test]
fn run_profile_schema_explains_omitted_pool_and_wake_defaults() {
    let run_plan = catalog()
        .tools
        .iter()
        .find(|tool| tool.tool_id == "athena_run_plan")
        .expect("run planning tool");
    let pool_description = run_plan
        .input_schema
        .pointer("/$defs/athena.execution.v1.NodeLaunchPolicy/properties/pool/description")
        .and_then(Value::as_str)
        .expect("pool default guidance");
    assert!(pool_description.contains("preserves lower-precedence policy"));

    let profile_description = run_plan
        .input_schema
        .pointer("/properties/run_profile/description")
        .and_then(Value::as_str)
        .expect("Run Profile default guidance");
    assert!(profile_description.contains("targeting the launching Agent"));
    assert!(profile_description.contains("new_once"));
    assert!(profile_description.contains("Use null to disable"));
}

#[test]
fn discovery_schema_accepts_attachment_and_published_source_selectors() {
    for input in [
        json!({
            "source_id": "attachment:11111111-2222-3333-4444-555555555555"
        }),
        json!({
            "repo_url": "github.com/athena/pipelines",
            "branch_name": "main"
        }),
        json!({
            "repo_url": "github.com/athena/pipelines",
            "commit_sha": "abc123"
        }),
    ] {
        let meta = validate_and_classify_session_tool("athena_get_discovery", &input)
            .expect("canonical discovery source selector");
        assert_eq!(meta.dispatch_target, ToolDispatchTarget::DiscoverySource);
    }
    for input in [
        json!({}),
        json!({"source_id": "repo:11111111-2222-3333-4444-555555555555"}),
        json!({"attachment_id": "11111111-2222-3333-4444-555555555555"}),
        json!({"repo_url": "github.com/athena/pipelines"}),
        json!({
            "repo_url": "github.com/athena/pipelines",
            "branch_name": "main",
            "commit_sha": "abc123"
        }),
        json!({
            "source_id": "attachment:11111111-2222-3333-4444-555555555555",
            "repo_url": "github.com/athena/pipelines",
            "branch_name": "main"
        }),
    ] {
        assert!(matches!(
            validate_and_classify_session_tool("athena_get_discovery", &input),
            Err(SessionToolInputError::InvalidInput { .. })
        ));
    }
}

#[test]
fn shared_inspection_inputs_are_scoped_to_read_operations() {
    let source_id = format!("attachment:{RUN_ID}");
    let workflow = json!({"source_id": source_id, "workflow_key": "main.py:main"});
    for view in ["overview", "nodes", "graph", "plan"] {
        validate_and_classify_session_tool(
            "athena_run_plan",
            &json!({
                "action": "preview", "workflow": workflow, "view": view,
                "offset": 0, "limit": 25,
            }),
        )
        .expect("scoped preview read");
    }
    validate_and_classify_session_tool(
        "athena_get_discovery",
        &json!({
            "source_id": source_id, "view": "graph", "workflow_key": "main.py:main",
            "path": "/edges", "read_mode": "text", "offset": 1, "value_sha256": "a".repeat(64),
        }),
    )
    .expect("exact graph text continuation");
    for input in [
        json!({"source_id": source_id, "view": "graph"}),
        json!({"source_id": source_id, "view": "workflows", "workflow_key": "main.py:main"}),
        json!({"source_id": source_id, "read_mode": "text", "offset": 1}),
        json!({"source_id": source_id, "read_mode": "text", "limit": 25}),
    ] {
        assert!(validate_and_classify_session_tool("athena_get_discovery", &input).is_err());
    }
    for action in ["create", "prepare_and_start"] {
        for (field, value) in [
            ("view", json!("overview")),
            ("path", json!("")),
            ("offset", json!(0)),
            ("limit", json!(25)),
            ("read_mode", json!("structured")),
            ("value_sha256", json!("a".repeat(64))),
        ] {
            let mut input = json!({"action": action, "workflow": workflow});
            input[field] = value;
            assert!(validate_and_classify_session_tool("athena_run_plan", &input).is_err());
        }
    }
}

#[test]
fn attachment_placement_schema_accepts_each_explicit_strategy() {
    for strategy in ["adopt", "reuse_existing", "portable", "published_head"] {
        validate_and_classify_session_tool(
            "athena_place_session_attachment",
            &json!({
                "attachment_id": "11111111-2222-3333-4444-555555555555",
                "compute_endpoint_id": "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee",
                "strategy": strategy,
            }),
        )
        .expect("canonical attachment placement input");
    }
}

#[test]
fn artifact_search_rejects_ambiguous_run_selectors() {
    assert!(matches!(
        validate_and_classify_session_tool(
            "athena_artifact",
            &json!({"action": "search", "run_id": RUN_ID, "run_number": 1}),
        ),
        Err(SessionToolInputError::InvalidInput { .. })
    ));
    assert!(matches!(
        validate_and_classify_session_tool(
            "athena_artifact",
            &json!({"action": "search", "run_id": RUN_ID, "run_numbers": [1, 2]}),
        ),
        Err(SessionToolInputError::InvalidInput { .. })
    ));
    validate_and_classify_session_tool(
        "athena_artifact",
        &json!({"action": "search", "run_numbers": [1, 2]}),
    )
    .expect("one canonical selector family");
}

#[test]
fn validator_composes_local_refs_all_of_not_and_const() {
    let schema = json!({
        "type": "object",
        "$defs": {
            "Kind": {"type": "string", "const": "canonical"}
        },
        "properties": {
            "kind": {"$ref": "#/$defs/Kind"},
            "mode": {"type": "string"},
            "conflict": {"type": "boolean"}
        },
        "required": ["kind", "mode"],
        "allOf": [
            {"properties": {"mode": {"const": "strict"}}},
            {"not": {"required": ["conflict"]}}
        ],
        "additionalProperties": false
    });
    assert!(
        crate::validate_json_schema(&json!({"kind": "canonical", "mode": "strict"}), &schema,)
            .is_ok()
    );
    assert!(
        crate::validate_json_schema(&json!({"kind": "other", "mode": "strict"}), &schema,).is_err()
    );
    assert!(
        crate::validate_json_schema(&json!({"kind": "canonical", "mode": "loose"}), &schema,)
            .is_err()
    );
    assert!(crate::validate_json_schema(
        &json!({"kind": "canonical", "mode": "strict", "conflict": true}),
        &schema,
    )
    .is_err());
}

#[test]
fn composed_catalog_schemas_are_enforced_by_the_trusted_validator() {
    validate_and_classify_session_tool(
        "athena_create_gate",
        &json!({
            "run_id": RUN_ID,
            "name": "after prep",
            "predicate": {"compound": {
                "operator": "COMPOUND_OPERATOR_AND",
                "predicates": [{"attemptStatus": {"node":"prep", "status":"ATTEMPT_STATUS_SUCCEEDED"}}]
            }},
            "actions": [{"wake": {"context":"Inspect the triggering event.", "agentMode":"WAKE_AGENT_MODE_NEW_ONCE"}}],
        }),
    )
    .expect("valid recursive gate predicate");

    assert!(matches!(
        validate_and_classify_session_tool(
            "athena_create_gate",
            &json!({
                "run_id": RUN_ID,
                "run_number": 1,
                "name": "ambiguous run",
                "predicate": {
                    "type": "attempt_status",
                    "node_id": "prep",
                    "status": "succeeded"
                },
                "actions": [{"pause": {}}],
            }),
        ),
        Err(SessionToolInputError::InvalidInput { message, .. })
            if message == "Provide exactly one of run_id or run_number."
    ));
    assert!(matches!(
        validate_and_classify_session_tool(
            "athena_skill",
            &json!({"action": "load", "skill_id": "current", "unexpected": true}),
        ),
        Err(SessionToolInputError::InvalidInput { message, .. })
            if message == "$.unexpected is not allowed"
    ));
}

#[test]
fn observe_series_discovery_bounds_the_requested_run_set() {
    for input in [
        json!({
            "action": "list_series",
            "run_ids": vec!["00000000-0000-0000-0000-000000000001"; 1_001],
        }),
        json!({
            "action": "list_series",
            "run_numbers": vec![1; 1_001],
        }),
    ] {
        assert!(matches!(
            validate_and_classify_session_tool("athena_observe", &input),
            Err(SessionToolInputError::InvalidInput { .. })
        ));
    }
}

#[test]
fn observe_step_is_numeric_and_scoped_to_raw_points() {
    let raw = json!({
        "action": "read_points",
        "series": {"run_id": RUN_ID, "node_id": "train", "name": "loss"},
        "mode": "raw",
    });
    for step in [json!(0), json!(-0.0), json!(0.25), json!(1000)] {
        let mut input = raw.clone();
        input["step"] = step;
        validate_and_classify_session_tool("athena_observe", &input)
            .expect("numeric exact step should be valid without a limit");
        input["limit"] = json!(1);
        input["cursor"] = json!("opaque-cursor");
        validate_and_classify_session_tool("athena_observe", &input)
            .expect("step reads retain pagination");
    }
    for step in [json!("1000"), json!(true), json!(null), json!([1000])] {
        let mut input = raw.clone();
        input["step"] = step;
        assert!(validate_and_classify_session_tool("athena_observe", &input).is_err());
    }
    for input in [
        json!({"action": "events", "run_ids": [RUN_ID], "step": 1000}),
        json!({"action": "list_series", "run_ids": [RUN_ID], "step": 1000}),
        json!({
            "action": "read_points",
            "series": raw["series"],
            "mode": "sampled",
            "step": 1000,
        }),
    ] {
        assert!(validate_and_classify_session_tool("athena_observe", &input).is_err());
    }
}

#[test]
fn observe_direction_is_scoped_to_events_and_raw_points() {
    let observe = catalog()
        .tools
        .iter()
        .find(|tool| tool.tool_id == "athena_observe")
        .expect("observe tool");
    assert_eq!(
        observe
            .input_schema
            .pointer("/properties/direction/default"),
        Some(&json!("backward"))
    );

    for input in [
        json!({
            "action": "events",
            "run_ids": [RUN_ID],
            "direction": "backward",
            "limit": 20,
        }),
        json!({
            "action": "read_points",
            "series": {"run_id": RUN_ID, "node_id": "train", "name": "loss"},
            "mode": "raw",
            "direction": "backward",
            "limit": 20,
        }),
    ] {
        validate_and_classify_session_tool("athena_observe", &input)
            .expect("backward cursor traversal should be valid");
    }

    for input in [
        json!({
            "action": "list_series",
            "run_ids": [RUN_ID],
            "direction": "backward",
        }),
        json!({
            "action": "read_points",
            "series": {"run_id": RUN_ID, "name": "loss"},
            "mode": "sampled",
            "max_points": 20,
            "direction": "backward",
        }),
        json!({
            "action": "events",
            "run_ids": [RUN_ID],
            "direction": "newest",
        }),
    ] {
        assert!(matches!(
            validate_and_classify_session_tool("athena_observe", &input),
            Err(SessionToolInputError::InvalidInput { .. })
        ));
    }
}

#[test]
fn gate_catalog_uses_immutable_gate_commands_and_explicit_wake_modes() {
    let names = session_tool_catalog_names();
    for name in [
        "athena_gate_get",
        "athena_create_gate",
        "athena_gate_control",
    ] {
        assert!(names.contains(&name), "missing canonical gate tool {name}");
    }
    for retired in [
        "athena_get_gate",
        "athena_delete_gate",
        "athena_update_gate",
        "athena_list_gates",
        "athena_inspect_gate",
        "athena_list_gate_firings",
        "athena_set_gate_budget",
        "athena_retire_gate",
    ] {
        assert!(!names.contains(&retired), "retired gate tool survived");
    }

    validate_and_classify_session_tool(
        "athena_create_gate",
        &json!({
            "run_id": RUN_ID,
            "name": "hold then wake",
            "predicate": {"runStatus": {"status": "RUN_STATUS_FAILED"}},
            "actions": [
                {"hold": {"node": "train"}},
                {"wake": {"context": "Inspect the failure.", "agentId": "11111111-2222-3333-4444-555555555555"}}
            ],
            "budget": {"unlimited": {}},
        }),
    )
    .expect("canonical gate create");

    for retired_field in [
        json!({"action": "pause"}),
        json!({"target_nodes": ["train"]}),
        json!({"human_only": true}),
        json!({"is_enabled": true}),
    ] {
        let mut input = json!({
            "run_id": RUN_ID,
            "name": "legacy",
            "predicate": {"runStatus": {"status": "RUN_STATUS_FAILED"}},
            "actions": [{"pause": {}}],
        });
        input
            .as_object_mut()
            .expect("object")
            .extend(retired_field.as_object().expect("object").clone());
        assert!(
            validate_and_classify_session_tool("athena_create_gate", &input).is_err(),
            "retired field was accepted: {retired_field}"
        );
    }

    let control_meta = validate_and_classify_session_tool(
        "athena_gate_control",
        &json!({
            "action": "set_budget",
            "run_number": 7,
            "gate_id": "11111111-2222-3333-4444-555555555555",
            "budget": {"remaining": "0"},
        }),
    )
    .expect("dedicated budget command");
    assert_eq!(control_meta.mutation_tier, ToolMutationTier::Mutating);
    assert_eq!(control_meta.concurrency, ToolConcurrency::Serial);
    assert!(validate_and_classify_session_tool(
        "athena_gate_control",
        &json!({
            "action": "set_budget",
            "run_number": 7,
            "gate_id": "11111111-2222-3333-4444-555555555555",
            "budget": 9_007_199_254_740_992_u64,
        }),
    )
    .is_err());

    let get_meta = validate_and_classify_session_tool(
        "athena_gate_get",
        &json!({"action": "list", "run_id": RUN_ID, "active_only": true}),
    )
    .expect("active-only gate list");
    assert_eq!(get_meta.mutation_tier, ToolMutationTier::ReadOnly);
    assert_eq!(get_meta.concurrency, ToolConcurrency::ParallelSafe);

    validate_and_classify_session_tool(
        "athena_gate_get",
        &json!({
            "action": "firings",
            "run_id": RUN_ID,
            "gate_id": "11111111-2222-3333-4444-555555555555",
            "before_sequence": "42",
            "limit": 25,
        }),
    )
    .expect("decimal-string firing cursor");
    assert!(validate_and_classify_session_tool(
        "athena_gate_get",
        &json!({
            "action": "firings",
            "run_id": RUN_ID,
            "gate_id": "11111111-2222-3333-4444-555555555555",
            "before_sequence": 42,
        }),
    )
    .is_err());

    validate_and_classify_session_tool(
        "athena_gate_get",
        &json!({
            "action": "inspect",
            "run_id": RUN_ID,
            "gate_id": RUN_ID,
        }),
    )
    .expect("gate inspection");
    validate_and_classify_session_tool(
        "athena_gate_control",
        &json!({
            "action": "retire",
            "run_id": RUN_ID,
            "gate_id": RUN_ID,
        }),
    )
    .expect("gate retirement");
    for (tool_name, invalid) in [
        (
            "athena_gate_get",
            json!({"action": "list", "run_id": RUN_ID, "gate_id": RUN_ID}),
        ),
        (
            "athena_gate_get",
            json!({"action": "inspect", "run_id": RUN_ID}),
        ),
        (
            "athena_gate_get",
            json!({"action": "firings", "run_id": RUN_ID, "gate_id": RUN_ID, "active_only": true}),
        ),
        (
            "athena_gate_control",
            json!({"action": "retire", "run_id": RUN_ID, "gate_id": RUN_ID, "budget": {"remaining": "0"}}),
        ),
        (
            "athena_gate_control",
            json!({"action": "set_budget", "run_id": RUN_ID, "gate_id": RUN_ID}),
        ),
    ] {
        assert!(
            validate_and_classify_session_tool(tool_name, &invalid).is_err(),
            "invalid consolidated gate input was accepted: {invalid}"
        );
    }

    assert!(
        validate_and_classify_session_tool(
            "athena_create_gate",
            &json!({
                "run_id": RUN_ID,
                "name": "ambiguous wake",
                "predicate": {"runStatus": {"status": "RUN_STATUS_FAILED"}},
                "actions": [{
                    "action": "wake",
                    "action_params": {"context": "Inspect the failure."}
                }],
            }),
        )
        .is_err(),
        "wake targets must be explicit"
    );
}

#[test]
fn mcp_surface_excludes_managed_runtime_helpers_and_rejects_invocation() {
    let external = tool_catalog_records(ToolSurface::Mcp);
    assert!(external.iter().any(|tool| tool.name == "athena_lab"));
    assert!(session_tool_record("athena_lab").is_none());
    assert!(matches!(
        validate_and_classify_tool(
            ToolSurface::SessionAgent,
            "athena_lab",
            &json!({"action": "list"})
        ),
        Err(SessionToolInputError::UnknownTool(_))
    ));
    for name in [
        "tool_search",
        "request_user_input",
        "current_time",
        "sleep",
        "athena_web",
    ] {
        assert!(!external.iter().any(|tool| tool.name == name));
        assert!(matches!(
            validate_and_classify_tool(ToolSurface::Mcp, name, &json!({})),
            Err(SessionToolInputError::UnknownTool(_))
        ));
        assert!(session_tool_record(name).is_some());
    }
    for name in [
        "exec_command",
        "write_stdin",
        "apply_patch",
        "athena_skill",
        "athena_run_plan",
    ] {
        assert!(external.iter().any(|tool| tool.name == name));
    }
    let input = json!({"action": "list"});
    assert_eq!(
        validate_and_classify_tool(ToolSurface::Mcp, "athena_skill", &input),
        validate_and_classify_session_tool("athena_skill", &input),
    );
}

#[test]
fn external_context_is_explicit_and_operation_validation_is_shared() {
    let operation = json!({"view": "overview", "repo_url": "github.com/athena/pipelines", "commit_sha": "a".repeat(40)});
    validate_and_classify_session_tool("athena_get_discovery", &operation).unwrap();
    assert!(
        validate_and_classify_tool(ToolSurface::Mcp, "athena_get_discovery", &operation).is_err()
    );
    for selector in ["lab_id", "session_id"] {
        let mut scoped = operation.clone();
        scoped[selector] = json!(RUN_ID);
        let external =
            validate_and_classify_tool(ToolSurface::Mcp, "athena_get_discovery", &scoped).unwrap();
        assert_eq!(
            external,
            validate_and_classify_session_tool("athena_get_discovery", &operation).unwrap()
        );
        assert!(validate_and_classify_session_tool("athena_get_discovery", &scoped).is_err());
        scoped["unknown_argument"] = json!(true);
        assert!(
            validate_and_classify_tool(ToolSurface::Mcp, "athena_get_discovery", &scoped).is_err()
        );
    }
    let mut ambiguous = operation;
    ambiguous["lab_id"] = json!(RUN_ID);
    ambiguous["session_id"] = json!(RUN_ID);
    assert!(
        validate_and_classify_tool(ToolSurface::Mcp, "athena_get_discovery", &ambiguous).is_err()
    );
    assert!(validate_and_classify_tool(
        ToolSurface::Mcp,
        "exec_command",
        &json!({"lab_id": RUN_ID, "cmd": "pwd"})
    )
    .is_err());
    validate_and_classify_tool(
        ToolSurface::Mcp,
        "exec_command",
        &json!({"session_id": RUN_ID, "cmd": "pwd"}),
    )
    .unwrap();
}

#[test]
fn native_resource_tools_remain_external_only() {
    for (name, input) in [
        ("athena_context", json!({"action": "identity"})),
        (
            "athena_session",
            json!({"action": "list", "lab_id": RUN_ID}),
        ),
        (
            "athena_agent_get",
            json!({"action": "inputs", "agent_id": RUN_ID}),
        ),
    ] {
        validate_and_classify_tool(ToolSurface::Mcp, name, &input).unwrap();
        assert!(matches!(
            validate_and_classify_session_tool(name, &input),
            Err(SessionToolInputError::UnknownTool(_))
        ));
    }
}

#[test]
fn direct_process_recovery_is_a_bounded_read_in_the_existing_session_tool() {
    let input = json!({"action": "processes", "session_id": RUN_ID, "limit": 100, "offset": 0});
    let meta = validate_and_classify_tool(ToolSurface::Mcp, "athena_session", &input).unwrap();
    assert_eq!(meta.mutation_tier, ToolMutationTier::ReadOnly);
    assert_eq!(meta.concurrency, ToolConcurrency::ParallelSafe);
    assert!(validate_and_classify_session_tool("athena_session", &input).is_err());
    for invalid in [
        json!({"action": "processes"}),
        json!({"action": "processes", "session_id": RUN_ID, "limit": 101}),
        json!({"action": "processes", "session_id": RUN_ID, "offset": -1}),
        json!({"action": "processes", "session_id": RUN_ID, "agent_id": RUN_ID}),
        json!({"action": "processes", "session_id": RUN_ID, "user_id": RUN_ID}),
    ] {
        assert!(validate_and_classify_tool(ToolSurface::Mcp, "athena_session", &invalid).is_err());
    }
}

#[test]
fn external_agent_items_use_canonical_cursor_direction() {
    for direction in [None, Some("backward"), Some("forward")] {
        let mut input = json!({"action": "items", "agent_id": RUN_ID});
        if let Some(direction) = direction {
            input["direction"] = json!(direction);
        }
        validate_and_classify_tool(ToolSurface::Mcp, "athena_agent_get", &input)
            .expect("canonical Agent item direction");
    }

    for input in [
        json!({"action": "items", "agent_id": RUN_ID, "page_anchor": 34}),
        json!({"action": "items", "agent_id": RUN_ID, "direction": "latest"}),
        json!({"action": "items", "agent_id": RUN_ID, "session_id": RUN_ID}),
    ] {
        assert!(matches!(
            validate_and_classify_tool(ToolSurface::Mcp, "athena_agent_get", &input),
            Err(SessionToolInputError::InvalidInput { .. })
        ));
    }
}

#[test]
fn attachment_git_reconcile_accepts_an_optional_exact_remote_head_on_both_surfaces() {
    for surface in [ToolSurface::SessionAgent, ToolSurface::Mcp] {
        let validate = |mut input: Value| {
            if surface == ToolSurface::Mcp {
                input["session_id"] = json!(RUN_ID);
            }
            validate_and_classify_tool(surface, "athena_attachment_git", &input)
        };
        for mode in ["ff_only", "merge", "rebase"] {
            let input = json!({"action": "reconcile", "mode": mode, "attachment_id": RUN_ID});
            validate(input.clone()).expect("unconstrained reconciliation remains valid");
            for sha in ["a".repeat(40), "B".repeat(64)] {
                let mut fenced = input.clone();
                fenced["expected_remote_head_sha"] = json!(sha);
                validate(fenced).expect("optional canonical SHA accepted");
            }
        }
        for sha in [
            json!(null),
            json!(7),
            json!(""),
            json!("main"),
            json!("a".repeat(39)),
            json!("g".repeat(40)),
            json!(format!(" {}", "a".repeat(40))),
        ] {
            assert!(
                validate(json!({
                    "action": "reconcile", "mode": "ff_only", "expected_remote_head_sha": sha,
                }))
                .is_err(),
                "invalid SHA must not become an unconstrained reconciliation"
            );
        }
        for action in ["commit", "publish"] {
            assert!(
                validate(json!({
                    "action": action, "expected_remote_head_sha": "a".repeat(40),
                }))
                .is_err(),
                "the reconcile fence is not a commit or publish argument"
            );
        }
        assert!(
            validate(json!({
                "action": "reconcile", "mode": "ff_only",
                "expected_published_head_sha": "a".repeat(40),
            }))
            .is_err(),
            "the removed name must not become an unconstrained reconciliation"
        );
    }
}

#[test]
fn inspector_inspection_accepts_serialized_build_revisions() {
    use crate::discovery_model::{InspectorBuildStatus, InspectorDescriptor};

    for revision in [None, Some("a".repeat(64))] {
        let inspector = InspectorDescriptor {
            name: "chart".into(),
            display_name: None,
            description: None,
            path: None,
            entry: Some("dist/index.html".into()),
            multi_run: None,
            build_status: Some(InspectorBuildStatus::Failed),
            build_error: Some("source failed to compile".into()),
            build_log: None,
            bundle_revision: revision,
        };
        let document = json!({
            "inspector": {
                "id": RUN_ID, "package_name": "chart", "source_id": format!("attachment:{RUN_ID}"),
                "source_kind": "attachment", "workspace_id": RUN_ID, "attachment_id": RUN_ID,
                "display_name": null, "inputs": {}, "created_at": "2026-10-10T00:00:00Z", "updated_at": null,
            },
            "build": {
                "observed_at": "2026-10-10T00:00:00Z", "materialization_binding_id": RUN_ID,
                "authoring_context_id": RUN_ID, "connection_generation": 1, "sequence": 1,
                "catalog_error": null, "inspector": inspector,
            },
            "recent_diagnostics": [],
        });
        validate_tool_inspection_document("athena_inspector", "inspector", &document)
            .expect("actual serialized build descriptor satisfies the inspection contract");
    }
}

#[test]
fn people_lookup_and_principal_filter_are_read_only_on_both_surfaces() {
    for surface in [ToolSurface::SessionAgent, ToolSurface::Mcp] {
        let scoped = |mut input: Value| {
            if surface == ToolSurface::Mcp {
                input["lab_id"] = json!(RUN_ID);
            }
            input
        };
        let meta = validate_and_classify_tool(
            surface,
            "athena_people",
            &scoped(json!({"query":"JJ", "limit":1})),
        )
        .unwrap();
        assert_eq!(meta.mutation_tier, ToolMutationTier::ReadOnly);
        assert_eq!(meta.concurrency, ToolConcurrency::ParallelSafe);
        assert!(validate_and_classify_tool(
            surface,
            "athena_people",
            &scoped(json!({"action":"delete"}))
        )
        .is_err());
        assert!(validate_and_classify_tool(
            surface,
            "athena_run_get",
            &scoped(json!({"action":"list", "scope":"all", "principal_user_id":RUN_ID}))
        )
        .is_ok());
        assert!(validate_and_classify_tool(
            surface,
            "athena_run_get",
            &scoped(json!({"action":"inspect", "run_id":RUN_ID, "principal_user_id":RUN_ID}))
        )
        .is_err());
    }
    validate_session_tool_output(
        "athena_people",
        &json!({"people":[{"user_id":RUN_ID,"display_name":"JJ"}],"next_offset":null}),
    )
    .unwrap();
}

#[test]
fn artifact_sorting_and_run_deletion_have_one_tool_contract() {
    for surface in [ToolSurface::SessionAgent, ToolSurface::Mcp] {
        let scoped = |mut input: Value| {
            if surface == ToolSurface::Mcp {
                input["lab_id"] = json!(RUN_ID);
            }
            input
        };
        for by in ["created_at", "size_bytes", "name"] {
            for order in ["asc", "desc"] {
                for limit in [1, 10, 100] {
                    validate_and_classify_tool(
                        surface,
                        "athena_artifact",
                        &scoped(json!({
                            "action":"search", "sort_by":by, "sort_order":order, "limit":limit,
                        })),
                    )
                    .unwrap();
                }
            }
        }
        for input in [
            json!({"action":"search", "limit":0}),
            json!({"action":"search", "limit":101}),
            json!({"action":"search", "sort_by":"storage"}),
            json!({"action":"search", "sort_order":"random"}),
            json!({"action":"get", "artifact_id":RUN_ID, "sort_by":"name"}),
        ] {
            assert!(
                validate_and_classify_tool(surface, "athena_artifact", &scoped(input)).is_err()
            );
        }
        for selector in [json!({"run_id":RUN_ID}), json!({"run_number":42})] {
            let mut input = scoped(selector);
            input["action"] = json!("delete");
            let meta = validate_and_classify_tool(surface, "athena_run_control", &input).unwrap();
            assert_eq!(meta.mutation_tier, ToolMutationTier::Destructive);
        }
    }
}

#[test]
fn artifact_lineage_requires_an_exact_id_and_has_a_closed_output_contract() {
    for surface in [ToolSurface::SessionAgent, ToolSurface::Mcp] {
        let scoped = |mut input: Value| {
            if surface == ToolSurface::Mcp {
                input["lab_id"] = json!(RUN_ID);
            }
            input
        };
        let input = scoped(json!({"action":"lineage","artifact_id":RUN_ID}));
        let meta = validate_and_classify_tool(surface, "athena_artifact", &input).unwrap();
        assert_eq!(meta.mutation_tier, ToolMutationTier::ReadOnly);
        assert!(validate_and_classify_tool(
            surface,
            "athena_artifact",
            &scoped(json!({"action":"lineage"}))
        )
        .is_err());
        let mut invalid = input.clone();
        invalid["artifact_id"] = json!("not-a-uuid");
        assert!(validate_and_classify_tool(surface, "athena_artifact", &invalid).is_err());
        for extra in [
            "run_id",
            "run_number",
            "run_ids",
            "run_numbers",
            "node_id",
            "mime_type",
            "tags",
            "content_hash",
            "name_pattern",
            "limit",
            "offset",
            "sort_by",
            "sort_order",
        ] {
            let mut invalid = input.clone();
            invalid[extra] = match extra {
                "run_id" => json!(RUN_ID),
                "run_ids" => json!([RUN_ID]),
                "run_number" | "limit" => json!(1),
                "run_numbers" => json!([1]),
                "offset" => json!(0),
                "tags" => json!(["test"]),
                "sort_by" => json!("name"),
                "sort_order" => json!("asc"),
                _ => json!("test"),
            };
            assert!(validate_and_classify_tool(surface, "athena_artifact", &invalid).is_err());
        }
    }
    let node = json!({"id":RUN_ID,"name":"input","run_id":null,"node_id":null,
        "created_at":"2026-01-01T00:00:00Z"});
    let output = json!({"artifact_id":RUN_ID,"artifact_name":"output","availability":"available",
        "inputs":[node.clone()],"outputs":[]});
    validate_session_tool_output("athena_artifact", &output).unwrap();
    for availability in ["available", "no_producer", "producer_history_deleted"] {
        let mut value = output.clone();
        value["availability"] = json!(availability);
        validate_session_tool_output("athena_artifact", &value).unwrap();
    }
    let mut missing = output.clone();
    missing.as_object_mut().unwrap().remove("availability");
    assert!(validate_session_tool_output("athena_artifact", &missing).is_err());
    let mut invalid = output.clone();
    invalid["availability"] = json!("unknown");
    assert!(validate_session_tool_output("athena_artifact", &invalid).is_err());
    let mut empty = output.clone();
    empty["inputs"] = json!([]);
    validate_session_tool_output("athena_artifact", &empty).unwrap();
    for key in ["artifact_id", "artifact_name", "inputs", "outputs"] {
        let mut invalid = output.clone();
        invalid.as_object_mut().unwrap().remove(key);
        assert!(validate_session_tool_output("athena_artifact", &invalid).is_err());
    }
    let mut invalid = output;
    invalid["inputs"][0]["unexpected"] = json!(true);
    assert!(validate_session_tool_output("athena_artifact", &invalid).is_err());
}

#[test]
fn artifact_delete_is_destructive_and_requires_an_exact_id_on_both_surfaces() {
    for surface in [ToolSurface::SessionAgent, ToolSurface::Mcp] {
        let scoped = |mut input: Value| {
            if surface == ToolSurface::Mcp {
                input["lab_id"] = json!(RUN_ID);
            }
            input
        };
        let meta = validate_and_classify_tool(
            surface,
            "athena_artifact",
            &scoped(json!({
                "action": "delete", "artifact_id": RUN_ID,
            })),
        )
        .unwrap();
        assert_eq!(meta.mutation_tier, ToolMutationTier::Destructive);
        assert_eq!(meta.concurrency, ToolConcurrency::Serial);
        for input in [
            json!({"action":"delete"}),
            json!({"action":"delete", "artifact_id":RUN_ID, "run_id":RUN_ID}),
            json!({"action":"delete", "artifact_id":RUN_ID, "limit":10}),
            json!({"action":"delete_preview", "artifact_id":RUN_ID}),
        ] {
            assert!(
                validate_and_classify_tool(surface, "athena_artifact", &scoped(input)).is_err()
            );
        }
        for action in ["get", "lineage"] {
            let meta = validate_and_classify_tool(
                surface,
                "athena_artifact",
                &scoped(json!({
                    "action":action, "artifact_id":RUN_ID,
                })),
            )
            .unwrap();
            assert_eq!(meta.mutation_tier, ToolMutationTier::ReadOnly);
            assert_eq!(meta.concurrency, ToolConcurrency::ParallelSafe);
        }
    }
    let output = json!({
        "artifact_id": RUN_ID, "artifact_deleted": true,
        "execution_outputs_tombstoned": 2, "managed_bytes_deleted": 42,
        "managed_bytes_shared": false, "warnings": [],
    });
    validate_session_tool_output("athena_artifact", &output).unwrap();
    let mut invalid = output.clone();
    invalid["artifact_deleted"] = json!(false);
    assert!(validate_session_tool_output("athena_artifact", &invalid).is_err());
    let mut invalid = output;
    invalid.as_object_mut().unwrap().remove("warnings");
    assert!(validate_session_tool_output("athena_artifact", &invalid).is_err());
}

#[test]
fn branch_creation_has_one_explicit_source_and_session_selection_has_no_creation_flag() {
    let base = serde_json::json!({"action":"create_branch", "lab_id":"11111111-1111-4111-8111-111111111111", "canonical_ref":"github.com/acme/repo", "name":"child", "idempotency_key":"create-child"});
    for source in [
        serde_json::json!({"from_branch":"main"}),
        serde_json::json!({"from_commit":"a".repeat(40)}),
    ] {
        let mut input = base.clone();
        input
            .as_object_mut()
            .unwrap()
            .extend(source.as_object().unwrap().clone());
        validate_and_classify_tool(ToolSurface::Mcp, "athena_repo", &input).unwrap();
    }
    assert!(validate_and_classify_tool(ToolSurface::Mcp, "athena_repo", &base).is_err());
    let mut both = base;
    both["from_commit"] = serde_json::json!("a".repeat(40));
    both["from_branch"] = serde_json::json!("main");
    assert!(validate_and_classify_tool(ToolSurface::Mcp, "athena_repo", &both).is_err());
    let mut session = serde_json::json!({"action":"create", "lab_id":"11111111-1111-4111-8111-111111111111", "idempotency_key":"session", "repos":[{"canonical_ref":"github.com/acme/repo", "branch_name":"child"}]});
    validate_and_classify_tool(ToolSurface::Mcp, "athena_session", &session).unwrap();
    session["repos"][0]["new_branch"] = serde_json::json!(true);
    assert!(validate_and_classify_tool(ToolSurface::Mcp, "athena_session", &session).is_err());
}

#[test]
fn retirement_uses_shared_inspection_and_rejects_the_old_remote_state() {
    let input = json!({"action":"retire_branch", "lab_id":RUN_ID,
        "canonical_ref":"github.com/example/repo", "branch_name":"experiment",
        "idempotency_key":"retirement", "offset":25, "limit":10, "path":""});
    validate_and_classify_tool(ToolSurface::Mcp, "athena_repo", &input).unwrap();
    let mut page = json!({"operation_id":RUN_ID, "retirement":"accepted",
        "cleanup":{"pending":100, "completed":0, "retained_repository_roots":0},
        "view":"retirement", "path":"", "kind":"array", "data":[], "details":[],
        "offset":25, "total":100, "next_offset":35, "value_sha256":null});
    validate_session_tool_output("athena_repo", &page).unwrap();
    page["remote_branch"] = json!("not_deleted");
    assert!(validate_session_tool_output("athena_repo", &page).is_err());
    let checkout = json!({"binding_id":RUN_ID, "endpoint_id":RUN_ID,
        "endpoint_status":"disconnected", "path":"/checkout", "binding_kind":"managed_worktree",
        "state":"waiting_for_endpoint", "command_id":null, "accepted_at":null,
        "completed_at":null, "last_error":null});
    validate_tool_inspection_document("athena_repo", "retirement", &json!([checkout])).unwrap();
    assert!(validate_tool_inspection_document(
        "athena_repo",
        "retirement",
        &json!([{"state":"unknown"}])
    )
    .is_err());
    let mut invalid = input;
    invalid["limit"] = json!(101);
    assert!(validate_and_classify_tool(ToolSurface::Mcp, "athena_repo", &invalid).is_err());
}

#[path = "credential_tests.rs"]
mod credentials;
