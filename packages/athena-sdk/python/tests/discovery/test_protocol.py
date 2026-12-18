from __future__ import annotations

import io
import json
import subprocess
from pathlib import Path
from unittest.mock import MagicMock

import pytest

from athena._proto.common.v1 import errors_pb2
from athena._proto.runtime.scanner.v1 import scanner_pb2
from athena.discovery import protocol


def _request_frame(workspace: Path) -> scanner_pb2.ScannerFrame:
    return scanner_pb2.ScannerFrame(
        request=scanner_pb2.ScanRequest(
            request_id="scan-1",
            workspace_path=str(workspace),
            candidate_paths=[
                str(path.relative_to(workspace)) for path in workspace.rglob("*") if path.is_file()
            ],
            extensions=[".py"],
        )
    )


def test_length_delimited_frame_round_trip() -> None:
    stream = io.BytesIO()
    frame = scanner_pb2.ScannerFrame(
        hello=scanner_pb2.ScannerHello(
            protocol_revision=protocol.PROTOCOL_REVISION,
            language="python",
            sdk_version="1.2.3",
        )
    )

    protocol.write_frame(stream, frame)
    stream.seek(0)

    decoded = protocol.read_frame(stream)
    assert decoded == frame


def test_scanner_hello_matches_rust_wire_fixture() -> None:
    fixture = (
        (Path(__file__).resolve().parents[5] / "testing/contracts/proto/scanner_hello.hex")
        .read_text(encoding="utf-8")
        .strip()
    )
    frame = scanner_pb2.ScannerFrame(
        hello=scanner_pb2.ScannerHello(
            protocol_revision=protocol.PROTOCOL_REVISION,
            language="python",
            sdk_version="0.1.0",
        )
    )

    assert frame.SerializeToString(deterministic=True).hex() == fixture


def test_request_limit_is_enforced_before_payload_allocation() -> None:
    stream = io.BytesIO(protocol._encode_varint(1024))

    try:
        protocol.read_frame(stream, limit_bytes=100)
    except protocol.ScannerProtocolError as exc:
        assert "limit is 100 bytes" in str(exc)
    else:
        raise AssertionError("oversized frame was accepted")


def test_scan_result_carries_typed_registry(tmp_path: Path) -> None:
    (tmp_path / "empty.py").write_text("VALUE = 1", encoding="utf-8")

    response = protocol._run_request(_request_frame(tmp_path).request)

    assert response.WhichOneof("body") == "result"
    assert response.result.request_id == "scan-1"
    assert response.result.block_registry.registry_revision == 2
    assert list(response.result.block_registry.blocks) == []
    assert list(response.result.block_registry.workflows) == []


def test_scan_request_applies_exact_exclusion_prefixes(tmp_path: Path) -> None:
    (tmp_path / "included.py").write_text(
        "from athena import block\n@block(name='Included')\ndef included(ctx): pass\n",
        encoding="utf-8",
    )
    excluded = tmp_path / "generated"
    excluded.mkdir()
    (excluded / "hidden.py").write_text(
        "from athena import block\n@block(name='Hidden')\ndef hidden(ctx): pass\n",
        encoding="utf-8",
    )
    request = _request_frame(tmp_path).request
    request.exclude_paths.append("generated")

    response = protocol._run_request(request)

    assert response.WhichOneof("body") == "result"
    assert [block.name for block in response.result.block_registry.blocks] == ["Included"]


def test_scan_result_carries_resolved_block_configs(tmp_path: Path) -> None:
    subprocess.run(["git", "init", "--quiet"], cwd=tmp_path, check=True)
    (tmp_path / "block.py").write_text(
        """
from athena import ConfigRef, block

@block(config=ConfigRef(search_path="conf", config_name="train"))
def train(ctx):
    return {}
""",
        encoding="utf-8",
    )
    config_dir = tmp_path / "conf"
    config_dir.mkdir()
    (config_dir / "train.yaml").write_text("epochs: 3\n", encoding="utf-8")

    response = protocol._run_request(
        scanner_pb2.ScanRequest(
            request_id="scan-1",
            workspace_path=str(tmp_path),
            candidate_paths=["block.py", "conf/train.yaml"],
            extensions=[".py"],
        )
    )

    assert response.WhichOneof("body") == "result"
    assert len(response.result.block_configs) == 1
    entry = response.result.block_configs[0]
    assert entry.block_key == "block.py:train"
    block = response.result.block_registry.blocks[0]
    assert block.config_ref.search_path == "conf"
    assert json.loads(entry.config.inline_bytes) == {"epochs": 3}
    assert list(response.result.issues) == []


def test_scan_shares_endpoint_candidates_for_sources_and_configs(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    candidates = (tmp_path / "block.py", tmp_path / "config.yaml")
    scanner = MagicMock()
    scanner.scan.return_value = scanner_pb2.ScanResult().block_registry
    scanner.issues = []
    scanner.exclude_paths = []
    resolve_configs = MagicMock(return_value=([], []))
    monkeypatch.setattr(protocol, "WorkspaceScanner", MagicMock(return_value=scanner))
    monkeypatch.setattr(protocol, "resolve_block_configs", resolve_configs)

    request = _request_frame(tmp_path).request
    request.candidate_paths.extend(["block.py", "config.yaml"])
    response = protocol._run_request(request)

    assert response.WhichOneof("body") == "result"
    scanner_candidates = scanner.scan.call_args.kwargs["candidate_files"]
    config_candidates = resolve_configs.call_args.kwargs["candidate_files"]
    assert scanner_candidates is config_candidates
    assert scanner_candidates == list(candidates)


def test_non_absolute_workspace_is_structured_failure() -> None:
    response = protocol._run_request(
        scanner_pb2.ScanRequest(
            request_id="scan-1",
            workspace_path="relative",
        )
    )

    assert response.WhichOneof("body") == "failed"
    assert response.failed.failure.kind == errors_pb2.FAILURE_KIND_INVALID_ARGUMENT
    assert response.failed.failure.code == "invalid_request"


def test_missing_extensions_are_a_structured_failure(tmp_path: Path) -> None:
    response = protocol._run_request(
        scanner_pb2.ScanRequest(
            request_id="scan-1",
            workspace_path=str(tmp_path),
        )
    )

    assert response.WhichOneof("body") == "failed"
    assert response.failed.failure.code == "invalid_request"
    assert response.failed.failure.message == "scan extensions must be non-empty dotted strings"


def test_frame_reader_rejects_closed_truncated_and_malformed_streams() -> None:
    with pytest.raises(EOFError, match="closed before a frame"):
        protocol.read_frame(io.BytesIO())

    with pytest.raises(protocol.ScannerProtocolError, match="truncated scanner frame length"):
        protocol.read_frame(io.BytesIO(b"\x80"))

    with pytest.raises(protocol.ScannerProtocolError, match="varint is too long"):
        protocol.read_frame(io.BytesIO(b"\x80" * 10))

    with pytest.raises(protocol.ScannerProtocolError, match="truncated scanner frame payload"):
        protocol.read_frame(io.BytesIO(protocol._encode_varint(2) + b"\x00"))

    malformed = io.BytesIO(protocol._encode_varint(1) + b"\xff")
    with pytest.raises(protocol.ScannerProtocolError, match="invalid scanner Protobuf frame"):
        protocol.read_frame(malformed)

    empty = scanner_pb2.ScannerFrame().SerializeToString()
    with pytest.raises(protocol.ScannerProtocolError, match="scanner frame has no body"):
        protocol.read_frame(io.BytesIO(protocol._encode_varint(len(empty)) + empty))


def test_frame_writer_enforces_result_limit_and_flushes() -> None:
    with pytest.raises(ValueError, match="cannot be negative"):
        protocol._encode_varint(-1)

    stream = MagicMock()
    frame = scanner_pb2.ScannerFrame(
        failed=scanner_pb2.ScanFailed(
            request_id="request",
            failure=errors_pb2.Failure(
                kind=errors_pb2.FAILURE_KIND_INTERNAL,
                code="result_too_large",
                message="too large",
                retryable=False,
                certainty=errors_pb2.FAILURE_CERTAINTY_KNOWN,
            ),
        )
    )
    with pytest.raises(protocol.ScannerProtocolError, match="limit is 1 bytes"):
        protocol.write_frame(stream, frame, limit_bytes=1)
    stream.write.assert_not_called()
    stream.flush.assert_not_called()

    protocol.write_frame(stream, frame)
    assert stream.write.call_count == 2
    stream.flush.assert_called_once_with()


def test_scan_request_validation_preserves_request_identity(tmp_path: Path) -> None:
    missing_id = _request_frame(tmp_path).request
    missing_id.request_id = "  "
    response = protocol._run_request(missing_id)
    assert response.failed.request_id == ""
    assert response.failed.failure.code == "invalid_request"
    assert response.failed.failure.message == "scan request_id must be non-empty"

    for extensions in ([], ["py"], ["."]):
        request = _request_frame(tmp_path).request
        del request.extensions[:]
        request.extensions.extend(extensions)
        response = protocol._run_request(request)
        assert response.failed.request_id == "scan-1"
        assert response.failed.failure.code == "invalid_request"


@pytest.mark.parametrize(
    ("error", "expected_code"),
    [
        (ValueError("Scan path escaped workspace"), "invalid_path"),
        (ValueError("not a worktree"), "invalid_worktree"),
        (RuntimeError("import exploded"), "scanner_failed"),
    ],
)
def test_scan_failures_are_classified_for_the_daemon(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    error: Exception,
    expected_code: str,
) -> None:
    scanner = MagicMock()
    scanner.scan.side_effect = error
    monkeypatch.setattr(protocol, "WorkspaceScanner", MagicMock(return_value=scanner))

    response = protocol._run_request(_request_frame(tmp_path).request)

    assert response.failed.request_id == "scan-1"
    assert response.failed.failure.code == expected_code
    assert response.failed.failure.message == str(error)


def test_serve_emits_hello_then_successful_result(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    request_stream = io.BytesIO()
    protocol.write_frame(request_stream, _request_frame(tmp_path))
    request_stream.seek(0)
    output_stream = io.BytesIO()
    monkeypatch.setattr(
        protocol,
        "_run_request",
        lambda request: scanner_pb2.ScannerFrame(
            result=scanner_pb2.ScanResult(request_id=request.request_id)
        ),
    )

    assert protocol.serve(request_stream, output_stream) == 0

    output_stream.seek(0)
    hello = protocol.read_frame(output_stream)
    result = protocol.read_frame(output_stream, limit_bytes=protocol.RESULT_LIMIT_BYTES)
    assert hello.hello.protocol_revision == protocol.PROTOCOL_REVISION
    assert hello.hello.language == "python"
    assert hello.hello.sdk_version
    assert result.result.request_id == "scan-1"


@pytest.mark.parametrize(
    "request_frame",
    [
        None,
        scanner_pb2.ScannerFrame(
            hello=scanner_pb2.ScannerHello(protocol_revision=protocol.PROTOCOL_REVISION)
        ),
    ],
)
def test_serve_reports_invalid_handshake_and_exits_two(
    request_frame: scanner_pb2.ScannerFrame | None,
) -> None:
    request_stream = io.BytesIO()
    if request_frame is not None:
        protocol.write_frame(request_stream, request_frame)
        request_stream.seek(0)
    output_stream = io.BytesIO()

    assert protocol.serve(request_stream, output_stream) == 2

    output_stream.seek(0)
    assert protocol.read_frame(output_stream).WhichOneof("body") == "hello"
    failure = protocol.read_frame(output_stream, limit_bytes=protocol.RESULT_LIMIT_BYTES)
    assert failure.failed.failure.code == "invalid_request"
    expected = (
        "closed before a frame"
        if request_frame is None
        else "expected ScanRequest after ScannerHello"
    )
    assert expected in failure.failed.failure.message


def test_serve_returns_one_for_structured_scan_failure(tmp_path: Path) -> None:
    request_stream = io.BytesIO()
    request = _request_frame(tmp_path)
    request.request.request_id = ""
    protocol.write_frame(request_stream, request)
    request_stream.seek(0)
    output_stream = io.BytesIO()

    assert protocol.serve(request_stream, output_stream) == 1
