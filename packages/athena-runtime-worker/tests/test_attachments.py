"""Tests for shared attachment parsing and formatting."""

from __future__ import annotations

import pytest

from athena_runtime_worker.attachments import format_attachments_context, parse_attachments


def test_external_artifact_and_preparing_run_do_not_invent_metadata() -> None:
    context = format_attachments_context(
        [
            {
                "artifact": {
                    "artifactId": "artifact-1",
                    "artifactName": "external.json",
                    "contentHash": None,
                    "sizeBytes": None,
                    "nodeId": None,
                    "runId": None,
                }
            },
            {
                "run": {
                    "runId": "run-1",
                    "runName": None,
                    "runNumber": 1,
                    "status": "RUN_STATUS_PREPARING",
                    "nodeCount": None,
                }
            },
        ]
    )
    assert 'Artifact: "external.json" (artifact-1)' in context
    assert "hash:" not in context
    assert "None" not in context
    assert "nodes" not in context


def test_run_node_context_keeps_the_run_scope() -> None:
    context = format_attachments_context(
        [
            {
                "runNode": {
                    "runId": "11111111-1111-4111-8111-111111111111",
                    "nodeId": "train",
                    "label": "Recorded node",
                    "blockKey": "blocks/train.py:train",
                    "status": "ATTEMPT_STATUS_RUNNING",
                }
            }
        ]
    )
    assert "Run: 11111111-1111-4111-8111-111111111111" in context
    assert "node ID: train" in context
    assert "status: running" in context
    assert "attachment:" not in context


def test_parse_attachments_accepts_current_wire_payloads_without_ui_metadata() -> None:
    parsed = parse_attachments(
        [
            {
                "artifact": {
                    "artifactId": "artifact-1",
                    "artifactName": "metrics.json",
                    "contentHash": "abcdef1234567890",
                    "sizeBytes": 1024,
                    "nodeId": "eval",
                    "runId": "run-1",
                }
            },
            {
                "pastedContent": {
                    "content": "print('hi')",
                    "preview": "print('hi')",
                    "lineCount": 1,
                    "charCount": 11,
                }
            },
        ]
    )

    assert parsed[0].artifact.size_bytes == 1024
    assert parsed[0].artifact.artifact_name == "metrics.json"
    assert parsed[1].pasted_content.content == "print('hi')"


def test_parse_attachments_covers_all_current_wire_types() -> None:
    parsed = parse_attachments(
        [
            {
                "pastedContent": {
                    "content": "print('hi')",
                    "preview": "print('hi')",
                    "lineCount": 1,
                    "charCount": 11,
                }
            },
            {
                "node": {
                    "attachmentId": "11111111-1111-4111-8111-111111111111",
                    "workflowKey": "pipelines/train.py:training",
                    "nodeId": "node-1",
                    "label": "train_model",
                    "blockKey": "pipelines/train.py:train_model",
                    "status": "ATTEMPT_STATUS_RUNNING",
                }
            },
            {
                "run": {
                    "runId": "run-1",
                    "runName": "Baseline",
                    "runNumber": 17,
                    "status": "RUN_STATUS_FAILED",
                    "nodeCount": 4,
                }
            },
            {
                "artifact": {
                    "artifactId": "artifact-1",
                    "artifactName": "metrics.json",
                    "sizeBytes": 1024,
                    "contentHash": "abcdef1234567890",
                    "nodeId": None,
                    "runId": None,
                }
            },
            {
                "workflow": {
                    "attachmentId": "11111111-1111-4111-8111-111111111111",
                    "workflowKey": "pipelines/train.py:training",
                    "workflowName": "training",
                    "nodeCount": 7,
                }
            },
        ]
    )

    assert [attachment.WhichOneof("attachment") for attachment in parsed] == [
        "pasted_content",
        "node",
        "run",
        "artifact",
        "workflow",
    ]


@pytest.mark.parametrize(
    "payload",
    [
        {},
        {"unknown": {}},
        "not-an-object",
        {"artifact": {}, "workflow": {}},
        {"artifact": {"bogus": 1}},
    ],
)
def test_parse_attachments_rejects_unknown_and_malformed_payloads(payload: object) -> None:
    with pytest.raises(ValueError, match="Invalid attachment payload at index 0"):
        parse_attachments([payload])


def test_parse_attachments_rejects_non_list_payloads() -> None:
    with pytest.raises(ValueError, match="attachments must be a list"):
        parse_attachments({"workflow": {}})


def test_format_attachments_context_uses_canonical_payloads() -> None:
    context = format_attachments_context(
        [
            {
                "workflow": {
                    "attachmentId": "11111111-1111-4111-8111-111111111111",
                    "workflowKey": "pipelines/train.py:training",
                    "workflowName": "training",
                    "nodeCount": 3,
                }
            }
        ]
    )

    assert context == (
        '[Workflow: "training" (key: pipelines/train.py:training, '
        "source: attachment:11111111-1111-4111-8111-111111111111) -- 3 nodes]"
    )


def test_format_node_attachment_context_includes_exact_discovery_identity() -> None:
    context = format_attachments_context(
        [
            {
                "node": {
                    "attachmentId": "11111111-1111-4111-8111-111111111111",
                    "workflowKey": "pipelines/train.py:training",
                    "nodeId": "train",
                    "label": "train_model",
                    "blockKey": "blocks/train.py:train_model",
                    "status": "ATTEMPT_STATUS_RUNNING",
                }
            }
        ]
    )

    assert context == (
        '[Node: "train_model" (node ID: train, workflow: pipelines/train.py:training, '
        "source: attachment:11111111-1111-4111-8111-111111111111, "
        "block: blocks/train.py:train_model) (status: running)]"
    )


def test_format_attachments_context_rejects_malformed_payloads() -> None:
    with pytest.raises(ValueError, match="Invalid attachment payload at index 0"):
        format_attachments_context([{"type": "unknown_type", "foo": "bar"}])
