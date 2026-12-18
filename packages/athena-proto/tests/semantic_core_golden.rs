use athena_proto::{
    common::v1 as common, run::v1 as run, session::v1 as session, value::v1 as value,
    workflow::v1 as workflow,
};
use prost::Message;
use prost_types::Timestamp;

const HUGE_INTEGER: &str = "100000000000000000000000000000000000000000000000000000000000000000123";
const VALUE_WIRE_HEX: &str = include_str!("../../../testing/contracts/proto/exact_value.hex");
const WORKFLOW_WIRE_HEX: &str = include_str!("../../../testing/contracts/proto/workflow_spec.hex");
const RUN_EVENT_WIRE_HEX: &str =
    include_str!("../../../testing/contracts/proto/run_gate_error.hex");
const SESSION_ORIGIN_WIRE_HEX: &str =
    include_str!("../../../testing/contracts/proto/session_origin.hex");
const AGENT_TURN_WIRE_HEX: &str = include_str!("../../../testing/contracts/proto/agent_turn.hex");
const AGENT_ITEM_WIRE_HEX: &str = include_str!("../../../testing/contracts/proto/agent_item.hex");

fn fixture_bytes(hex: &str) -> Vec<u8> {
    let hex = hex.trim().as_bytes();
    assert_eq!(hex.len() % 2, 0, "fixture must contain complete bytes");
    hex.chunks_exact(2)
        .map(|pair| {
            let text = std::str::from_utf8(pair).expect("fixture is UTF-8");
            u8::from_str_radix(text, 16).expect("fixture contains hexadecimal bytes")
        })
        .collect()
}

fn integer(raw: &str) -> value::Value {
    value::Value {
        kind: Some(value::value::Kind::IntegerDecimal(raw.to_string())),
    }
}

fn input(name: &str) -> workflow::ValueExpression {
    workflow::ValueExpression {
        expression: Some(workflow::value_expression::Expression::Input(
            workflow::InputReference {
                name: name.to_string(),
            },
        )),
    }
}

fn output(node_id: &str, output_name: &str) -> workflow::ValueExpression {
    workflow::ValueExpression {
        expression: Some(workflow::value_expression::Expression::Output(
            workflow::OutputReference {
                node_id: node_id.to_string(),
                output_name: output_name.to_string(),
            },
        )),
    }
}

fn literal(value: value::Value) -> workflow::ValueExpression {
    workflow::ValueExpression {
        expression: Some(workflow::value_expression::Expression::Literal(value)),
    }
}

fn call(block_key: &str) -> workflow::CallNode {
    workflow::CallNode {
        source: Some(workflow::CallSource {
            source: Some(workflow::call_source::Source::BlockKey(
                block_key.to_string(),
            )),
        }),
        code_selector: None,
        allow_failure: false,
    }
}

#[test]
fn exact_value_matches_python_and_preserves_unbounded_integer_bytes() {
    let exact_json = format!(r#"{{"n":{HUGE_INTEGER}}}"#).into_bytes();
    let message = value::Value {
        kind: Some(value::value::Kind::ObjectValue(value::ObjectValue {
            fields: vec![
                value::ObjectField {
                    name: "integer".to_string(),
                    value: Some(integer(HUGE_INTEGER)),
                },
                value::ObjectField {
                    name: "encoded".to_string(),
                    value: Some(value::Value {
                        kind: Some(value::value::Kind::EncodedValue(value::EncodedValue {
                            codec: "json".to_string(),
                            body: Some(value::encoded_value::Body::InlineBytes(exact_json)),
                            media_type: Some("application/json".to_string()),
                            schema_uri: None,
                        })),
                    }),
                },
            ],
        })),
    };

    assert_eq!(
        value::Value::decode(fixture_bytes(VALUE_WIRE_HEX).as_slice())
            .expect("decode Python Value fixture"),
        message,
    );
}

#[test]
fn recursive_workflow_matches_python_in_every_expression_position() {
    let message = workflow::WorkflowSpec {
        interface: Some(workflow::WorkflowInterface {
            inputs: vec![workflow::WorkflowInput {
                name: "seed".to_string(),
                value_type: workflow::WorkflowValueType::ControlValue.into(),
                required: Some(true),
                default_value: None,
                description: None,
                validation_schema: None,
            }],
            outputs: vec!["result".to_string()],
        }),
        ir: Some(workflow::WorkflowIr {
            nodes: vec![
                workflow::WorkflowNode {
                    id: "source".to_string(),
                    label: "Source".to_string(),
                    kind: Some(workflow::workflow_node::Kind::Call(call(
                        "blocks/source.py:source",
                    ))),
                    inputs: Vec::new(),
                },
                workflow::WorkflowNode {
                    id: "sink".to_string(),
                    label: "Sink".to_string(),
                    kind: Some(workflow::workflow_node::Kind::Call(call(
                        "blocks/sink.py:sink",
                    ))),
                    inputs: vec![workflow::NamedValueExpression {
                        name: "payload".to_string(),
                        value: Some(workflow::ValueExpression {
                            expression: Some(workflow::value_expression::Expression::Object(
                                workflow::ExpressionObject {
                                    fields: vec![
                                        workflow::NamedValueExpression {
                                            name: "items".to_string(),
                                            value: Some(workflow::ValueExpression {
                                                expression: Some(
                                                    workflow::value_expression::Expression::List(
                                                        workflow::ExpressionList {
                                                            items: vec![
                                                                input("seed"),
                                                                output("source", "value"),
                                                            ],
                                                        },
                                                    ),
                                                ),
                                            }),
                                        },
                                        workflow::NamedValueExpression {
                                            name: "guard".to_string(),
                                            value: Some(workflow::ValueExpression {
                                                expression: Some(
                                                    workflow::value_expression::Expression::Operation(
                                                        workflow::OperationExpression {
                                                            operator: workflow::WorkflowExpressionOperator::GreaterThan.into(),
                                                            arguments: vec![
                                                                output("source", "score"),
                                                                literal(integer(HUGE_INTEGER)),
                                                            ],
                                                        },
                                                    ),
                                                ),
                                            }),
                                        },
                                    ],
                                },
                            )),
                        }),
                    }],
                },
            ],
            outputs: vec![workflow::NamedValueExpression {
                name: "result".to_string(),
                value: Some(output("sink", "result")),
            }],
        }),
    };

    assert_eq!(
        workflow::WorkflowSpec::decode(fixture_bytes(WORKFLOW_WIRE_HEX).as_slice())
            .expect("decode Python WorkflowSpec fixture"),
        message,
    );
}

#[test]
fn typed_gate_error_event_matches_python_at_microsecond_precision() {
    let message = run::RunEvent {
        event_id: 41,
        run_id: "00000000-0000-0000-0000-000000000001".to_string(),
        run_sequence: 17,
        execution_attempt_id: Some("00000000-0000-0000-0000-000000000002".to_string()),
        event_name: Some("evaluation_error".to_string()),
        node_id: Some("gate-node".to_string()),
        created_at: Some(Timestamp {
            seconds: 1_800_000_000,
            nanos: 123_456_000,
        }),
        payload: Some(run::run_event::Payload::Gate(run::GateEvent {
            change: Some(run::gate_event::Change::Error(run::GateErrorEvent {
                trigger_event_id: 40,
                gate_ids: vec!["00000000-0000-0000-0000-000000000003".to_string()],
                failure: Some(common::Failure {
                    kind: common::FailureKind::Internal.into(),
                    code: "gate_evaluation_failed".to_string(),
                    message: "Invalid gate graph".to_string(),
                    retryable: false,
                    certainty: common::FailureCertainty::Known.into(),
                }),
            })),
        })),
        display: Some(run::RunEventDisplay {
            category: "gate".to_string(),
            severity: run::RunEventDisplaySeverity::Error.into(),
            summary: "Gate evaluation failed".to_string(),
            detail: None,
        }),
    };

    assert_eq!(
        run::RunEvent::decode(fixture_bytes(RUN_EVENT_WIRE_HEX).as_slice())
            .expect("decode Python RunEvent fixture"),
        message,
    );
}

#[test]
fn private_session_origin_matches_python_without_placement_identity() {
    let session_id = "00000000-0000-0000-0000-000000000010";
    let agent_id = "00000000-0000-0000-0000-000000000011";
    let message = session::SessionOrigin {
        session: Some(session::Session {
            id: session_id.to_string(),
            title: "candidate search".to_string(),
            repos: vec![session::SessionRepo {
                id: "00000000-0000-0000-0000-000000000012".to_string(),
                position: 0,
                repo: Some(session::Repo {
                    canonical_ref: "github.com/acme/training".to_string(),
                    name: "training".to_string(),
                }),
                branch_name: "candidate".to_string(),
                seed_branch_name: Some("main".to_string()),
                selection_version: 7,
                authoring: Some(session::SessionRepoAuthoringProjection {
                    state: session::SessionRepoAuthoringState::Available.into(),
                    head_sha: Some("0123456789abcdef".to_string()),
                    dirty: Some(false),
                    preparation_failure: None,
                }),
            }],
            authoring_compute_pool_id: None,
            authoring_pool_version: 0,
        }),
        agent: Some(session::Agent {
            id: agent_id.to_string(),
            parent_agent_id: None,
            status: "idle".to_string(),
            activity: None,
            active_tools: Vec::new(),
            session_id: session_id.to_string(),
            approval_mode: athena_proto::common::v1::AgentApprovalMode::Ask.into(),
            effective_approval_mode: athena_proto::common::v1::AgentApprovalMode::Ask.into(),
            created_at: Some(Timestamp {
                seconds: 1_800_000_100,
                nanos: 654_321_000,
            }),
            model_route_id: "00000000-0000-0000-0000-000000000013".to_string(),
            thinking: None,
            closed_at: None,
            authority: None,
            memory_namespaces: None,
        }),
    };

    assert_eq!(
        session::SessionOrigin::decode(fixture_bytes(SESSION_ORIGIN_WIRE_HEX).as_slice())
            .expect("decode Python SessionOrigin fixture"),
        message,
    );
}

#[test]
fn receipt_scoped_gated_turn_matches_python_with_typed_parameters() {
    let message = session::AgentTurn {
        final_text: None,
        receipt_id: "00000000-0000-0000-0000-000000000020".to_string(),
        agent_id: "00000000-0000-0000-0000-000000000011".to_string(),
        turn_id: Some("00000000-0000-0000-0000-000000000021".to_string()),
        status: session::AgentTurnStatus::WaitingForApproval.into(),
        pending_request: Some(session::agent_turn::PendingRequest::Approval(
            session::AgentApprovalRequest {
                request_id: "approval-1".to_string(),
                kind: session::AgentApprovalRequestKind::Tool.into(),
                summary: "Session wants to use athena_run_workflow.".to_string(),
                reason: Some("Mutating action requires approval.".to_string()),
                tool_name: Some("athena_run_workflow".to_string()),
                parameters: Some(integer(HUGE_INTEGER)),
                command: Vec::new(),
                cwd: None,
                file_changes: Vec::new(),
                ordinal: 1,
                total: 2,
            },
        )),
    };

    assert_eq!(
        session::AgentTurn::decode(fixture_bytes(AGENT_TURN_WIRE_HEX).as_slice())
            .expect("decode Python AgentTurn fixture"),
        message,
    );
}

#[test]
fn typed_agent_item_matches_python_and_preserves_unbounded_integer_input() {
    let message = session::AgentItem {
        id: "00000000-0000-0000-0000-000000000030".to_string(),
        agent_id: "00000000-0000-0000-0000-000000000011".to_string(),
        sequence: 9,
        turn_id: Some("00000000-0000-0000-0000-000000000021".to_string()),
        created_at: Some(Timestamp {
            seconds: 1_800_000_200,
            nanos: 111_222_000,
        }),
        content: Some(session::agent_item::Content::ToolCall(
            session::AgentToolCall {
                call_id: "00000000-0000-0000-0000-000000000031".to_string(),
                provider_call_id: Some("provider-call-9".to_string()),
                tool_name: "athena_run_workflow".to_string(),
                input: Some(integer(HUGE_INTEGER)),
                state: None,
            },
        )),
    };

    assert_eq!(
        session::AgentItem::decode(fixture_bytes(AGENT_ITEM_WIRE_HEX).as_slice())
            .expect("decode Python AgentItem fixture"),
        message,
    );
}
