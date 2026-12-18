"""Framed Protobuf protocol for the disposable workspace scanner.

Stdout is reserved exclusively for length-delimited ``ScannerFrame`` values.
All diagnostics, including output produced while importing repository modules,
are redirected to stderr.
"""

from __future__ import annotations

import contextlib
import sys
from pathlib import Path
from typing import BinaryIO

import athena
from athena._proto.common.v1 import errors_pb2
from athena._proto.runtime.scanner.v1 import scanner_pb2
from athena.discovery._scanner import (
    WorkspaceScanner,
    _has_symlink_component,
    _is_excluded_candidate,
)
from athena.discovery.config_refs import resolve_block_configs

PROTOCOL_REVISION = 8
REQUEST_LIMIT_BYTES = 8 * 1024 * 1024
RESULT_LIMIT_BYTES = 64 * 1024 * 1024


class ScannerProtocolError(RuntimeError):
    """The daemon sent a malformed or out-of-sequence scanner frame."""


def _encode_varint(value: int) -> bytes:
    if value < 0:
        raise ValueError("frame length cannot be negative")
    encoded = bytearray()
    while value > 0x7F:
        encoded.append((value & 0x7F) | 0x80)
        value >>= 7
    encoded.append(value)
    return bytes(encoded)


def _read_varint(stream: BinaryIO) -> int:
    value = 0
    for shift in range(0, 70, 7):
        raw = stream.read(1)
        if not raw:
            if shift == 0:
                raise EOFError("scanner request stream closed before a frame")
            raise ScannerProtocolError("truncated scanner frame length")
        byte = raw[0]
        value |= (byte & 0x7F) << shift
        if byte & 0x80 == 0:
            return value
    raise ScannerProtocolError("scanner frame length varint is too long")


def read_frame(
    stream: BinaryIO,
    *,
    limit_bytes: int = REQUEST_LIMIT_BYTES,
) -> scanner_pb2.ScannerFrame:
    """Read and decode one bounded length-delimited scanner frame."""

    frame_length = _read_varint(stream)
    if frame_length > limit_bytes:
        raise ScannerProtocolError(
            f"scanner frame is {frame_length} bytes; limit is {limit_bytes} bytes"
        )
    payload = stream.read(frame_length)
    if len(payload) != frame_length:
        raise ScannerProtocolError("truncated scanner frame payload")
    frame = scanner_pb2.ScannerFrame()
    try:
        frame.ParseFromString(payload)
    except Exception as exc:
        raise ScannerProtocolError(f"invalid scanner Protobuf frame: {exc}") from exc
    if frame.WhichOneof("body") is None:
        raise ScannerProtocolError("scanner frame has no body")
    return frame


def write_frame(
    stream: BinaryIO,
    frame: scanner_pb2.ScannerFrame,
    *,
    limit_bytes: int = RESULT_LIMIT_BYTES,
) -> None:
    """Encode and flush one bounded length-delimited scanner frame."""

    payload = frame.SerializeToString()
    if len(payload) > limit_bytes:
        raise ScannerProtocolError(
            f"scanner frame is {len(payload)} bytes; limit is {limit_bytes} bytes"
        )
    stream.write(_encode_varint(len(payload)))
    stream.write(payload)
    stream.flush()


def _scan_failure(
    request_id: str,
    code: str,
    message: str,
    *,
    kind: errors_pb2.FailureKind = errors_pb2.FAILURE_KIND_INVALID_ARGUMENT,
    retryable: bool = False,
) -> scanner_pb2.ScannerFrame:
    return scanner_pb2.ScannerFrame(
        failed=scanner_pb2.ScanFailed(
            request_id=request_id,
            failure=errors_pb2.Failure(
                kind=kind,
                code=code,
                message=message,
                retryable=retryable,
                certainty=errors_pb2.FAILURE_CERTAINTY_KNOWN,
            ),
        )
    )


def _run_request(request: scanner_pb2.ScanRequest) -> scanner_pb2.ScannerFrame:
    request_id = request.request_id.strip()
    if not request_id:
        return _scan_failure(
            "",
            "invalid_request",
            "scan request_id must be non-empty",
        )

    raw_workspace = request.workspace_path.strip()
    workspace_path = Path(raw_workspace)
    if not raw_workspace or not workspace_path.is_absolute():
        return _scan_failure(
            request_id,
            "invalid_request",
            "scan workspace_path must be absolute",
        )

    extensions = list(request.extensions)
    if not extensions or any(
        not extension.startswith(".") or len(extension) < 2 for extension in extensions
    ):
        return _scan_failure(
            request_id,
            "invalid_request",
            "scan extensions must be non-empty dotted strings",
        )

    scan_paths = list(request.scan_paths) or None
    exclude_paths = list(request.exclude_paths)
    try:
        # Repository imports are untrusted with respect to stdout. Keep the
        # protocol channel clean even when an imported module prints.
        with contextlib.redirect_stdout(sys.stderr):
            scanner = WorkspaceScanner(
                workspace_path,
                scan_paths=scan_paths,
                extensions=extensions,
                exclude_paths=exclude_paths,
            )
            candidate_files = []
            for raw_path in request.candidate_paths:
                relative = Path(raw_path)
                if not raw_path or relative.is_absolute() or ".." in relative.parts:
                    raise ValueError("Scan path must be repository-relative")
                candidate = workspace_path / relative
                if _has_symlink_component(candidate, relative_to=workspace_path):
                    raise ValueError("Scan path must not traverse a symlink")
                if not _is_excluded_candidate(relative, scanner.exclude_paths):
                    candidate_files.append(candidate)
            registry = scanner.scan(candidate_files=candidate_files)
            block_configs, config_issues = resolve_block_configs(
                registry,
                workspace_path=workspace_path,
                candidate_files=candidate_files,
            )
    except ValueError as exc:
        code = (
            "invalid_path"
            if str(exc).startswith(("Scan path ", "Exclude path "))
            else "invalid_worktree"
        )
        return _scan_failure(request_id, code, str(exc))
    except Exception as exc:
        return _scan_failure(
            request_id,
            "scanner_failed",
            str(exc),
            kind=errors_pb2.FAILURE_KIND_INTERNAL,
        )

    return scanner_pb2.ScannerFrame(
        result=scanner_pb2.ScanResult(
            request_id=request_id,
            block_registry=registry,
            block_configs=block_configs,
            issues=[*scanner.issues, *config_issues],
        )
    )


def serve(stdin: BinaryIO, stdout: BinaryIO) -> int:
    """Serve exactly one scanner handshake and exit."""

    hello = scanner_pb2.ScannerFrame(
        hello=scanner_pb2.ScannerHello(
            protocol_revision=PROTOCOL_REVISION,
            language="python",
            sdk_version=athena.__version__,
        )
    )
    write_frame(stdout, hello, limit_bytes=REQUEST_LIMIT_BYTES)

    try:
        frame = read_frame(stdin, limit_bytes=REQUEST_LIMIT_BYTES)
    except (EOFError, ScannerProtocolError) as exc:
        write_frame(
            stdout,
            _scan_failure(
                "",
                "invalid_request",
                str(exc),
            ),
        )
        return 2

    if frame.WhichOneof("body") != "request":
        write_frame(
            stdout,
            _scan_failure(
                "",
                "invalid_request",
                "expected ScanRequest after ScannerHello",
            ),
        )
        return 2

    response = _run_request(frame.request)
    write_frame(stdout, response, limit_bytes=RESULT_LIMIT_BYTES)
    return 0 if response.WhichOneof("body") == "result" else 1


def main() -> None:
    """Run the scanner protocol on process stdio."""

    raise SystemExit(serve(sys.stdin.buffer, sys.stdout.buffer))


if __name__ == "__main__":
    main()
