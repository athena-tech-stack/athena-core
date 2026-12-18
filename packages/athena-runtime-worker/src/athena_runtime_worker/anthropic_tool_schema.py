"""Dependency-free projection of canonical tools for Anthropic Messages.

The canonical catalog remains unchanged. This module owns only the provider
wire projection so production and external acceptance fixtures can share the
exact transformation without importing the HTTP or worker runtime.
"""

from __future__ import annotations

import json
from copy import deepcopy
from typing import Any


class AnthropicToolSchemaProjectionError(RuntimeError):
    """Raised when a canonical tool cannot be made Anthropic-compatible."""


_ROOT_COMBINATORS = ("allOf", "anyOf", "oneOf")


def anthropic_tool_definitions(tools: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Project canonical tool definitions onto Anthropic's accepted schema subset.

    Anthropic rejects ``allOf``, ``anyOf``, and ``oneOf`` at an input schema's
    root but accepts them below it. Keep Athena's canonical schema untouched:
    flatten only root combinators for this outbound payload and retain their
    selection constraints in the provider-only description. The control plane
    still validates every concrete tool call against the complete catalog.
    """

    return [_anthropic_tool_definition(tool) for tool in tools]


def _anthropic_tool_definition(tool: dict[str, Any]) -> dict[str, Any]:
    projected = deepcopy(tool)
    tool_name = projected.get("name")
    if not isinstance(tool_name, str) or not tool_name:
        raise AnthropicToolSchemaProjectionError("tool definition is missing a name")

    schema = projected.get("input_schema")
    if not isinstance(schema, dict) or schema.get("type") != "object":
        raise AnthropicToolSchemaProjectionError(
            f"{tool_name}: input_schema must be an object schema"
        )

    descriptions: list[str] = []
    for keyword in _ROOT_COMBINATORS:
        branches = schema.pop(keyword, None)
        if branches is None:
            continue
        descriptions.extend(
            _flatten_anthropic_root_combinator(
                schema,
                tool_name=tool_name,
                keyword=keyword,
                branches=branches,
            )
        )

    if descriptions:
        description = projected.get("description")
        if not isinstance(description, str):
            raise AnthropicToolSchemaProjectionError(f"{tool_name}: description must be a string")
        projected["description"] = "\n".join(descriptions) + "\n\n" + description
    return projected


def _flatten_anthropic_root_combinator(
    schema: dict[str, Any],
    *,
    tool_name: str,
    keyword: str,
    branches: Any,
) -> list[str]:
    if not isinstance(branches, list) or not branches:
        raise AnthropicToolSchemaProjectionError(
            f"{tool_name}: root {keyword} must contain one or more object branches"
        )

    required_groups: list[list[str]] = []
    unflattened_branches: list[dict[str, Any]] = []
    for branch in branches:
        if not isinstance(branch, dict):
            raise AnthropicToolSchemaProjectionError(
                f"{tool_name}: root {keyword} branch must be an object"
            )
        required = _branch_required_fields(branch, tool_name=tool_name, keyword=keyword)
        if required:
            required_groups.append(required)
        retained_property_constraint = _merge_anthropic_branch_properties(
            schema,
            branch,
            tool_name=tool_name,
            keyword=keyword,
        )
        if keyword == "allOf":
            _merge_anthropic_all_of_required(schema, required, tool_name=tool_name)

        if retained_property_constraint or set(branch) - {
            "properties",
            "required",
            "description",
            "default",
        }:
            unflattened_branches.append(branch)

    guidance = _anthropic_root_combinator_guidance(keyword, required_groups)
    if unflattened_branches:
        constraint = json.dumps(
            {keyword: unflattened_branches},
            sort_keys=True,
            separators=(",", ": "),
        )
        guidance.append(f"Additional server-enforced JSON Schema constraint: {constraint}")
    return guidance


def _branch_required_fields(
    branch: dict[str, Any],
    *,
    tool_name: str,
    keyword: str,
) -> list[str]:
    required = branch.get("required")
    if required is None:
        return []
    if not isinstance(required, list) or any(
        not isinstance(field, str) or not field for field in required
    ):
        raise AnthropicToolSchemaProjectionError(
            f"{tool_name}: root {keyword} branch required fields must be non-empty strings"
        )
    return list(required)


def _merge_anthropic_branch_properties(
    schema: dict[str, Any],
    branch: dict[str, Any],
    *,
    tool_name: str,
    keyword: str,
) -> bool:
    branch_properties = branch.get("properties")
    if branch_properties is None:
        return False
    if not isinstance(branch_properties, dict):
        raise AnthropicToolSchemaProjectionError(
            f"{tool_name}: root {keyword} branch properties must be an object"
        )

    properties = schema.setdefault("properties", {})
    if not isinstance(properties, dict):
        raise AnthropicToolSchemaProjectionError(f"{tool_name}: root properties must be an object")
    retained_constraint = False
    for field, field_schema in branch_properties.items():
        existing = properties.get(field)
        if existing is None:
            properties[field] = deepcopy(field_schema)
        elif field_schema == {}:
            # The branch only lists this field as allowed. Its root schema still applies.
            continue
        elif existing != field_schema and _is_compatible_property_narrowing(existing, field_schema):
            # Keep the broader root property and carry the branch-specific
            # discriminator in the provider description. Rust still validates
            # the untouched canonical oneOf after the model calls the tool.
            retained_constraint = True
        elif existing != field_schema:
            raise AnthropicToolSchemaProjectionError(
                f"{tool_name}: root {keyword} redefines property {field!r}"
            )
    return retained_constraint


def _is_compatible_property_narrowing(existing: Any, branch: Any) -> bool:
    if not isinstance(existing, dict) or not isinstance(branch, dict):
        return False
    if set(branch) == {"properties"} and isinstance(branch["properties"], dict):
        properties = existing.get("properties")
        return isinstance(properties, dict) and all(
            key in properties
            and (
                constraint == properties[key]
                or _is_compatible_property_narrowing(properties[key], constraint)
            )
            for key, constraint in branch["properties"].items()
        )
    if branch == {"not": {}}:
        # JSON Schema's empty schema accepts every value, so negating it
        # accepts none. In a property branch this forbids that property and is
        # therefore a valid narrowing of any root property schema.
        return True
    if "const" in branch:
        value = branch["const"]
        if existing.get("const") == value:
            return True
        enum = existing.get("enum")
        if isinstance(enum, list) and value in enum:
            return True
        json_type = existing.get("type")
        return (
            (json_type == "string" and isinstance(value, str))
            or (json_type == "boolean" and isinstance(value, bool))
            or (json_type == "integer" and isinstance(value, int) and not isinstance(value, bool))
            or (
                json_type == "number"
                and isinstance(value, (int, float))
                and not isinstance(value, bool)
            )
        )
    branch_enum = branch.get("enum")
    existing_enum = existing.get("enum")
    return (
        isinstance(branch_enum, list)
        and isinstance(existing_enum, list)
        and set(map(json.dumps, branch_enum)) <= set(map(json.dumps, existing_enum))
    )


def _merge_anthropic_all_of_required(
    schema: dict[str, Any], required: list[str], *, tool_name: str
) -> None:
    if not required:
        return
    root_required = schema.setdefault("required", [])
    if not isinstance(root_required, list) or any(
        not isinstance(field, str) or not field for field in root_required
    ):
        raise AnthropicToolSchemaProjectionError(
            f"{tool_name}: root required fields must be non-empty strings"
        )
    for field in required:
        if field not in root_required:
            root_required.append(field)


def _anthropic_root_combinator_guidance(
    keyword: str, required_groups: list[list[str]]
) -> list[str]:
    if not required_groups:
        return []

    groups = "; ".join(" + ".join(group) for group in required_groups)
    if keyword == "oneOf":
        return [f"Provide exactly one of these field groups: {groups}."]
    if keyword == "anyOf":
        return [f"Provide at least one of these field groups: {groups}."]
    return [f"Provide all of these field groups: {groups}."]


__all__ = ["AnthropicToolSchemaProjectionError", "anthropic_tool_definitions"]
