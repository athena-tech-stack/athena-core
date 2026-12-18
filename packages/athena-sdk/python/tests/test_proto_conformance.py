import os
from pathlib import Path

from google.protobuf.message import Message
from google.protobuf.timestamp_pb2 import Timestamp

from athena._proto.common.v1 import errors_pb2 as errors_pb
from athena._proto.common.v1 import permissions_pb2 as permissions_pb
from athena._proto.run.v1 import event_pb2 as event_pb
from athena._proto.runtime.block.v1 import block_worker_pb2 as block_worker_pb
from athena._proto.session.v1 import agent_pb2 as agent_pb
from athena._proto.session.v1 import repo_pb2 as repo_pb
from athena._proto.session.v1 import session_pb2 as session_pb
from athena._proto.value.v1 import value_pb2 as value_pb
from athena._proto.workflow.v1 import workflow_pb2 as workflow_pb

FIXTURES = Path(__file__).resolve().parents[4] / "testing" / "contracts" / "proto"
HUGE_INTEGER = "100000000000000000000000000000000000000000000000000000000000000000123"


def _fixture(name: str) -> str:
    return (FIXTURES / name).read_text().strip()


def _assert_fixture(name: str, message: Message) -> None:
    serialized = message.SerializeToString(deterministic=True).hex()
    path = FIXTURES / name
    if os.environ.get("ATHENA_UPDATE_PROTO_GOLDENS") == "1":
        path.write_text(f"{serialized}\n")
    assert serialized == _fixture(name)


def _input(name: str) -> workflow_pb.ValueExpression:
    return workflow_pb.ValueExpression(input=workflow_pb.InputReference(name=name))


def _output(node_id: str, output_name: str) -> workflow_pb.ValueExpression:
    return workflow_pb.ValueExpression(
        output=workflow_pb.OutputReference(node_id=node_id, output_name=output_name)
    )


def test_exact_value_matches_rust_and_preserves_unbounded_integer_bytes() -> None:
    message = value_pb.Value(
        object_value=value_pb.ObjectValue(
            fields=[
                value_pb.ObjectField(
                    name="integer",
                    value=value_pb.Value(integer_decimal=HUGE_INTEGER),
                ),
                value_pb.ObjectField(
                    name="encoded",
                    value=value_pb.Value(
                        encoded_value=value_pb.EncodedValue(
                            codec="json",
                            inline_bytes=f'{{"n":{HUGE_INTEGER}}}'.encode(),
                            media_type="application/json",
                        )
                    ),
                ),
            ]
        )
    )

    _assert_fixture("exact_value.hex", message)


def test_recursive_workflow_matches_rust_in_every_expression_position() -> None:
    message = workflow_pb.WorkflowSpec(
        interface=workflow_pb.WorkflowInterface(
            inputs=[
                workflow_pb.WorkflowInput(
                    name="seed",
                    value_type=workflow_pb.WORKFLOW_VALUE_TYPE_CONTROL_VALUE,
                    required=True,
                )
            ],
            outputs=["result"],
        ),
        ir=workflow_pb.WorkflowIr(
            nodes=[
                workflow_pb.WorkflowNode(
                    id="source",
                    label="Source",
                    call=workflow_pb.CallNode(
                        source=workflow_pb.CallSource(block_key="blocks/source.py:source")
                    ),
                ),
                workflow_pb.WorkflowNode(
                    id="sink",
                    label="Sink",
                    call=workflow_pb.CallNode(
                        source=workflow_pb.CallSource(block_key="blocks/sink.py:sink")
                    ),
                    inputs=[
                        workflow_pb.NamedValueExpression(
                            name="payload",
                            value=workflow_pb.ValueExpression(
                                object=workflow_pb.ExpressionObject(
                                    fields=[
                                        workflow_pb.NamedValueExpression(
                                            name="items",
                                            value=workflow_pb.ValueExpression(
                                                list=workflow_pb.ExpressionList(
                                                    items=[
                                                        _input("seed"),
                                                        _output("source", "value"),
                                                    ]
                                                )
                                            ),
                                        ),
                                        workflow_pb.NamedValueExpression(
                                            name="guard",
                                            value=workflow_pb.ValueExpression(
                                                operation=workflow_pb.OperationExpression(
                                                    operator=workflow_pb.WORKFLOW_EXPRESSION_OPERATOR_GREATER_THAN,
                                                    arguments=[
                                                        _output("source", "score"),
                                                        workflow_pb.ValueExpression(
                                                            literal=value_pb.Value(
                                                                integer_decimal=HUGE_INTEGER
                                                            )
                                                        ),
                                                    ],
                                                )
                                            ),
                                        ),
                                    ]
                                )
                            ),
                        )
                    ],
                ),
            ],
            outputs=[
                workflow_pb.NamedValueExpression(name="result", value=_output("sink", "result"))
            ],
        ),
    )

    _assert_fixture("workflow_spec.hex", message)


def test_typed_gate_error_matches_rust_at_microsecond_precision() -> None:
    message = event_pb.RunEvent(
        event_id=41,
        run_id="00000000-0000-0000-0000-000000000001",
        run_sequence=17,
        execution_attempt_id="00000000-0000-0000-0000-000000000002",
        event_name="evaluation_error",
        node_id="gate-node",
        created_at=Timestamp(seconds=1_800_000_000, nanos=123_456_000),
        gate=event_pb.GateEvent(
            error=event_pb.GateErrorEvent(
                trigger_event_id=40,
                gate_ids=["00000000-0000-0000-0000-000000000003"],
                failure=errors_pb.Failure(
                    kind=errors_pb.FAILURE_KIND_INTERNAL,
                    code="gate_evaluation_failed",
                    message="Invalid gate graph",
                    retryable=False,
                    certainty=errors_pb.FAILURE_CERTAINTY_KNOWN,
                ),
            )
        ),
        display=event_pb.RunEventDisplay(
            category="gate",
            severity=event_pb.RUN_EVENT_DISPLAY_SEVERITY_ERROR,
            summary="Gate evaluation failed",
        ),
    )

    _assert_fixture("run_gate_error.hex", message)


def test_private_session_origin_matches_rust_without_placement_identity() -> None:
    session_id = "00000000-0000-0000-0000-000000000010"
    agent_id = "00000000-0000-0000-0000-000000000011"
    message = session_pb.SessionOrigin(
        session=session_pb.Session(
            id=session_id,
            title="candidate search",
            repos=[
                session_pb.SessionRepo(
                    id="00000000-0000-0000-0000-000000000012",
                    position=0,
                    repo=repo_pb.Repo(
                        canonical_ref="github.com/acme/training",
                        name="training",
                    ),
                    branch_name="candidate",
                    seed_branch_name="main",
                    selection_version=7,
                    authoring=session_pb.SessionRepoAuthoringProjection(
                        state=session_pb.SESSION_REPO_AUTHORING_STATE_AVAILABLE,
                        head_sha="0123456789abcdef",
                        dirty=False,
                    ),
                )
            ],
        ),
        agent=agent_pb.Agent(
            id=agent_id,
            status="idle",
            session_id=session_id,
            approval_mode=permissions_pb.AGENT_APPROVAL_MODE_ASK,
            effective_approval_mode=permissions_pb.AGENT_APPROVAL_MODE_ASK,
            created_at=Timestamp(seconds=1_800_000_100, nanos=654_321_000),
            model_route_id="00000000-0000-0000-0000-000000000013",
        ),
    )

    _assert_fixture("session_origin.hex", message)


def test_agent_approval_mode_preserves_skip_wire_compatibility() -> None:
    assert permissions_pb.AGENT_APPROVAL_MODE_ASK == 1
    assert permissions_pb.AGENT_APPROVAL_MODE_SKIP == 2
    assert permissions_pb.AGENT_APPROVAL_MODE_EDITS == 3


def test_receipt_scoped_gated_turn_matches_rust_with_typed_parameters() -> None:
    message = agent_pb.AgentTurn(
        receipt_id="00000000-0000-0000-0000-000000000020",
        agent_id="00000000-0000-0000-0000-000000000011",
        turn_id="00000000-0000-0000-0000-000000000021",
        status=agent_pb.AGENT_TURN_STATUS_WAITING_FOR_APPROVAL,
        approval=agent_pb.AgentApprovalRequest(
            request_id="approval-1",
            kind=agent_pb.AGENT_APPROVAL_REQUEST_KIND_TOOL,
            summary="Session wants to use athena_run_workflow.",
            reason="Mutating action requires approval.",
            tool_name="athena_run_workflow",
            parameters=value_pb.Value(integer_decimal=HUGE_INTEGER),
            ordinal=1,
            total=2,
        ),
    )

    _assert_fixture("agent_turn.hex", message)


def test_typed_agent_item_matches_rust_and_preserves_unbounded_integer_input() -> None:
    message = agent_pb.AgentItem(
        id="00000000-0000-0000-0000-000000000030",
        agent_id="00000000-0000-0000-0000-000000000011",
        sequence=9,
        turn_id="00000000-0000-0000-0000-000000000021",
        created_at=Timestamp(seconds=1_800_000_200, nanos=111_222_000),
        tool_call=agent_pb.AgentToolCall(
            call_id="00000000-0000-0000-0000-000000000031",
            provider_call_id="provider-call-9",
            tool_name="athena_run_workflow",
            input=value_pb.Value(integer_decimal=HUGE_INTEGER),
        ),
    )

    _assert_fixture("agent_item.hex", message)


def test_block_worker_hello_matches_the_rust_wire_fixture() -> None:
    message = block_worker_pb.OpenWorkerRequest(
        worker_id="worker-1",
        worker_version="0.1.0",
        protocol_revision=block_worker_pb.BLOCK_WORKER_PROTOCOL_REVISION_EXACT_V18,
        process_id=42,
    )

    _assert_fixture("block_worker_hello.hex", message)
