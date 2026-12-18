"""Exact JSON object envelopes for the runtime-worker contract."""

from __future__ import annotations

import json
from typing import Any

from ._pb import pb


def _reject_nonfinite(token: str) -> None:
    raise ValueError(f"non-finite JSON number {token}")


def decode_json_object(value: pb.JsonObject) -> dict[str, Any]:
    try:
        decoded = json.loads(
            value.utf8_json.decode("utf-8"),
            parse_constant=_reject_nonfinite,
        )
    except (UnicodeDecodeError, json.JSONDecodeError, ValueError) as exc:
        raise ValueError("runtime JSON object is not valid UTF-8 JSON") from exc
    if not isinstance(decoded, dict):
        raise ValueError("runtime JSON envelope must contain an object")
    return decoded


def encode_json_object(value: dict[str, Any]) -> pb.JsonObject:
    return pb.JsonObject(
        utf8_json=json.dumps(
            value,
            separators=(",", ":"),
            ensure_ascii=False,
            allow_nan=False,
        ).encode("utf-8")
    )
