"""Validation and normalization of Run command arguments."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import Any
from uuid import UUID


def _normalize_node_ids(node_ids: Sequence[str], *, action_name: str) -> tuple[str, ...]:
    if isinstance(node_ids, (str, bytes, bytearray)) or not isinstance(node_ids, Sequence):
        raise TypeError(f"{action_name} node_ids must be a sequence of strings")
    requested = tuple(node_ids)
    if not requested:
        raise ValueError(f"{action_name} requires at least one node ID")
    normalized = tuple(
        sorted(_require_nonempty("node ID", node_id).strip() for node_id in requested)
    )
    if len(set(normalized)) != len(normalized):
        raise ValueError(f"{action_name} node IDs must be unique")
    return normalized


def _require_nonempty(field_name: str, value: Any) -> str:
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"{field_name} must be a non-empty string")
    return value


def _require_canonical_text(field_name: str, value: Any) -> str:
    normalized = _require_nonempty(field_name, value)
    if normalized != normalized.strip():
        raise ValueError(f"{field_name} must not have surrounding whitespace")
    return normalized


def _uuid(value: UUID | str, *, field_name: str) -> UUID:
    if isinstance(value, UUID):
        return value
    try:
        return UUID(value)
    except (TypeError, ValueError, AttributeError) as exc:
        raise ValueError(f"{field_name} must be a UUID") from exc


def _require_review_ids(
    node_ids: tuple[str, ...], expected_review_ids: Mapping[str, str]
) -> dict[str, str]:
    if set(expected_review_ids) != set(node_ids):
        raise ValueError("expected_review_ids must identify every requested node exactly once")
    return {
        node: _require_nonempty("expected_review_ids", expected_review_ids[node])
        for node in node_ids
    }


def _prepare_standalone_inputs(inputs: Mapping[str, Any]) -> dict[str, Any]:
    from athena._structured_values import InlineBudget
    from athena._value_tree import OutputReference, is_value_leaf, snapshot_input
    from athena.value_wire import PreparedBulkValue, encode_bulk_value

    def _prepare(value: Any) -> Any:
        if isinstance(value, OutputReference):
            return value
        if isinstance(value, dict):
            return {name: _prepare(item) for name, item in value.items()}
        if isinstance(value, list):
            return [_prepare(item) for item in value]
        if is_value_leaf(value):
            return value
        return PreparedBulkValue(*encode_bulk_value(value))

    budget = InlineBudget()
    return {
        name: _prepare(budget.plan(snapshot_input(inputs[name]), path=name))
        for name in sorted(inputs)
    }
