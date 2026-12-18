import os
from pathlib import Path

from athena_runtime_worker._pb import pb

FIXTURE = (
    Path(__file__).resolve().parents[3]
    / "testing"
    / "contracts"
    / "proto"
    / "runtime_worker_hello.hex"
)


def test_runtime_worker_hello_matches_the_cross_language_wire_fixture() -> None:
    message = pb.Hello(
        worker_id="worker-1",
        version="0.1.0",
        adapters=[
            pb.INFERENCE_ADAPTER_ANTHROPIC_MESSAGES,
            pb.INFERENCE_ADAPTER_OPENAI_RESPONSES,
            pb.INFERENCE_ADAPTER_OPENAI_CHAT_COMPLETIONS,
        ],
        tool_catalog_hash="sha256:abc",
        protocol_revision=pb.RUNTIME_WORKER_PROTOCOL_REVISION_ORDERED_CONTEXT,
    )

    serialized = message.SerializeToString(deterministic=True).hex()
    if os.environ.get("ATHENA_UPDATE_PROTO_GOLDENS") == "1":
        FIXTURE.write_text(f"{serialized}\n")
    assert serialized == FIXTURE.read_text().strip()


def test_selected_tools_match_the_rust_assignment_wire_fixture() -> None:
    message = pb.TurnContextInputs(
        context_generation=42,
        selected_tools=[
            pb.SelectedTool(tool_id="athena:exec_command", revision="sha256:abc"),
            pb.SelectedTool(tool_id="athena:run_control", revision="sha256:def"),
        ],
    )
    path = FIXTURE.with_name("runtime_worker_selection.hex")
    serialized = message.SerializeToString(deterministic=True).hex()
    if os.environ.get("ATHENA_UPDATE_PROTO_GOLDENS") == "1":
        path.write_text(f"{serialized}\n")
    assert serialized == path.read_text().strip()
    assert "active_tools" not in pb.CompactionResult.DESCRIPTOR.fields_by_name


def test_worker_proto_does_not_collide_with_sdk_athena_namespace() -> None:
    import sys

    from athena_runtime_worker import _pb

    assert _pb.pb.__name__ == (
        "athena_runtime_worker.generated.athena.runtime.worker.v1.runtime_worker_pb2"
    )
    assert not any(entry.endswith("athena_runtime_worker/generated") for entry in sys.path)
