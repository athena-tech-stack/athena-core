"""Focused tests for the dependency-free Anthropic tool projection."""

from __future__ import annotations

import os
import subprocess
import sys
from copy import deepcopy
from pathlib import Path

import athena_runtime_worker
from athena_runtime_worker.anthropic_tool_schema import anthropic_tool_definitions


def test_anthropic_tool_definitions_preserve_canonical_input() -> None:
    canonical = [
        {
            "name": "action_tool",
            "description": "Perform one action.",
            "input_schema": {
                "type": "object",
                "properties": {
                    "action": {"type": "string", "enum": ["read", "write"]},
                    "value": {"type": "string"},
                },
                "required": ["action"],
                "oneOf": [
                    {
                        "properties": {"action": {"const": "read"}},
                        "required": ["action"],
                    },
                    {
                        "properties": {"action": {"const": "write"}},
                        "required": ["action", "value"],
                    },
                ],
            },
        }
    ]
    snapshot = deepcopy(canonical)

    projected = anthropic_tool_definitions(canonical)

    assert canonical == snapshot
    assert "oneOf" not in projected[0]["input_schema"]
    assert projected[0]["description"].startswith(
        "Provide exactly one of these field groups: action; action + value."
    )


def test_anthropic_projection_accepts_a_branch_that_forbids_a_root_property() -> None:
    canonical = [
        {
            "name": "discovery_tool",
            "description": "Inspect discovery data.",
            "input_schema": {
                "type": "object",
                "properties": {
                    "view": {"type": "string", "enum": ["graph", "overview"]},
                    "workflow_key": {"type": "string"},
                },
                "oneOf": [
                    {
                        "properties": {"view": {"const": "graph"}},
                        "required": ["view", "workflow_key"],
                    },
                    {
                        "properties": {
                            "view": {"const": "overview"},
                            "workflow_key": {"not": {}},
                        }
                    },
                ],
            },
        }
    ]

    projected = anthropic_tool_definitions(canonical)[0]

    assert "oneOf" not in projected["input_schema"]
    assert projected["input_schema"]["properties"]["workflow_key"] == {"type": "string"}
    assert '"workflow_key": {"not": {}}' in projected["description"]


def test_projection_module_import_does_not_require_worker_dependencies() -> None:
    source_root = Path(__file__).resolve().parents[1] / "src"
    environment = dict(os.environ)
    environment["PYTHONPATH"] = str(source_root)
    result = subprocess.run(
        [
            sys.executable,
            "-S",
            "-c",
            (
                "from athena_runtime_worker.anthropic_tool_schema "
                "import anthropic_tool_definitions; "
                "assert anthropic_tool_definitions([]) == []; "
                "import sys; "
                "assert 'httpx' not in sys.modules; "
                "assert 'grpc' not in sys.modules"
            ),
        ],
        check=False,
        capture_output=True,
        env=environment,
        text=True,
    )
    assert result.returncode == 0, result.stderr


def test_package_root_preserves_lazy_worker_exports() -> None:
    from athena_runtime_worker.worker import RuntimeWorker, WorkerConfig

    assert athena_runtime_worker.RuntimeWorker is RuntimeWorker
    assert athena_runtime_worker.WorkerConfig is WorkerConfig
