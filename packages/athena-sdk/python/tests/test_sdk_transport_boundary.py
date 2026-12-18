"""CI guardrail: research and orchestration SDK managers must stay 100% typed gRPC."""

from __future__ import annotations

import ast
from pathlib import Path

import pytest

SDK_SRC = Path(__file__).resolve().parents[1] / "src" / "athena"

GRPC_ONLY_MANAGERS = (
    "runs.py",
    "metrics.py",
    "artifacts.py",
    "notes.py",
    "session_resources.py",
    "run_profiles.py",
    "_agent_resource.py",
    "_repo_resource.py",
    "run_events.py",
    "inference.py",
)

FORBIDDEN_IDENTIFIERS = frozenset({"_http", "_http_client", "_require_http"})


def _collect_violations(source_path: Path) -> list[str]:
    tree = ast.parse(source_path.read_text(encoding="utf-8"), filename=str(source_path))
    violations: list[str] = []

    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                if alias.name == "httpx" or alias.name.startswith("httpx."):
                    violations.append(f"line {node.lineno}: imports {alias.name}")
        elif isinstance(node, ast.ImportFrom):
            module = node.module or ""
            if module == "httpx" or module.startswith("httpx."):
                violations.append(f"line {node.lineno}: imports from {module}")
        elif isinstance(node, ast.Name):
            if node.id in FORBIDDEN_IDENTIFIERS:
                violations.append(f"line {node.lineno}: references {node.id}")
        elif isinstance(node, ast.Attribute):
            if node.attr in FORBIDDEN_IDENTIFIERS:
                violations.append(f"line {node.lineno}: accesses .{node.attr}")
        elif isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
            if node.name in FORBIDDEN_IDENTIFIERS:
                violations.append(f"line {node.lineno}: defines {node.name}()")
            all_args = [
                *node.args.posonlyargs,
                *node.args.args,
                *node.args.kwonlyargs,
            ]
            if node.args.vararg is not None:
                all_args.append(node.args.vararg)
            if node.args.kwarg is not None:
                all_args.append(node.args.kwarg)
            for arg in all_args:
                if arg.arg in FORBIDDEN_IDENTIFIERS or arg.arg == "http_client":
                    violations.append(f"line {node.lineno}: parameter {arg.arg} on {node.name}()")

    return violations


@pytest.mark.parametrize("filename", GRPC_ONLY_MANAGERS)
def test_manager_has_no_rest_http_control_plane_dependency(filename: str) -> None:
    path = SDK_SRC / filename
    assert path.is_file(), f"Expected SDK manager module at {path}"
    violations = _collect_violations(path)
    assert not violations, (
        f"{filename} must use typed gRPC transports only (no httpx/_http_client/_require_http): "
        + "; ".join(violations)
    )
