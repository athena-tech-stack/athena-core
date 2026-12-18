"""Validated assignment-scoped inference targets.

Rust resolves durable model routing and credential policy before dispatch. The
worker consumes that immutable snapshot exactly once: it selects the advertised
wire adapter, calls the supplied request URL, and applies only the supplied auth
scheme. No provider name, hostname, or model id is reinterpreted here.
"""

from __future__ import annotations

import re
from dataclasses import dataclass, field
from typing import Any
from urllib.parse import urlsplit

from ._pb import pb

_HEADER_NAME = re.compile(r"^[!#$%&'*+\-.^_`|~0-9A-Za-z]+$")

SUPPORTED_ADAPTERS = (
    pb.INFERENCE_ADAPTER_ANTHROPIC_MESSAGES,
    pb.INFERENCE_ADAPTER_OPENAI_RESPONSES,
    pb.INFERENCE_ADAPTER_OPENAI_CHAT_COMPLETIONS,
)

ADAPTER_STORAGE_NAMES = {
    pb.INFERENCE_ADAPTER_ANTHROPIC_MESSAGES: "anthropic_messages",
    pb.INFERENCE_ADAPTER_OPENAI_RESPONSES: "openai_responses",
    pb.INFERENCE_ADAPTER_OPENAI_CHAT_COMPLETIONS: "openai_chat_completions",
}


@dataclass(frozen=True, slots=True)
class ResolvedInferenceTarget:
    """One complete, non-durable upstream routing snapshot."""

    route_id: str
    adapter: int
    endpoint_url: str
    model_key: str
    auth_scheme: int
    ephemeral_credential: str = field(repr=False)
    auth_header_name: str = ""
    thinking: str | int | None = None

    @classmethod
    def from_proto(cls, value: Any) -> ResolvedInferenceTarget:
        route_id = str(value.route_id).strip()
        if not route_id:
            raise ValueError("inference_target.route_id is required")

        adapter = int(value.adapter)
        if adapter not in SUPPORTED_ADAPTERS:
            raise ValueError("inference_target.adapter is unsupported")

        endpoint_url = str(value.endpoint_url).strip()
        parsed = urlsplit(endpoint_url)
        if parsed.scheme not in {"http", "https"} or not parsed.netloc or parsed.hostname is None:
            raise ValueError("inference_target.endpoint_url must be an absolute HTTP(S) URL")
        if parsed.username is not None or parsed.password is not None:
            raise ValueError("inference_target.endpoint_url must not contain credentials")
        if parsed.fragment:
            raise ValueError("inference_target.endpoint_url must not contain a fragment")

        model_key = str(value.model_key).strip()
        if not model_key:
            raise ValueError("inference_target.model_key is required")

        auth_scheme = int(value.auth_scheme)
        credential = str(value.ephemeral_credential)
        header_name = str(value.auth_header_name).strip()
        if "\r" in credential or "\n" in credential:
            raise ValueError("inference_target.ephemeral_credential is not a valid header value")
        if auth_scheme == pb.INFERENCE_AUTH_SCHEME_NONE:
            if credential.strip() or header_name:
                raise ValueError(
                    "inference_target with no auth must not carry a credential or auth header"
                )
        elif auth_scheme == pb.INFERENCE_AUTH_SCHEME_BEARER:
            if not credential.strip():
                raise ValueError(
                    "inference_target.ephemeral_credential is required for bearer auth"
                )
            if header_name:
                raise ValueError(
                    "inference_target with bearer auth must not override the Authorization header"
                )
        elif auth_scheme == pb.INFERENCE_AUTH_SCHEME_HEADER:
            if not credential.strip():
                raise ValueError(
                    "inference_target.ephemeral_credential is required for header auth"
                )
            if not header_name or _HEADER_NAME.fullmatch(header_name) is None:
                raise ValueError("inference_target.auth_header_name must be a valid HTTP header")
            name = header_name.lower()
            if name in {
                "host",
                "connection",
                "forwarded",
                "expect",
                "te",
                "trailer",
                "transfer-encoding",
                "upgrade",
                "keep-alive",
                "metadata-flavor",
                "x-google-metadata-request",
                "metadata",
            } or name.startswith(("proxy-", "content-", "x-forwarded-")):
                raise ValueError(
                    "inference_target.auth_header_name is reserved for the HTTP transport"
                )
        else:
            raise ValueError("inference_target.auth_scheme is unsupported")

        thinking = None
        if value.HasField("thinking"):
            control = value.thinking.WhichOneof("control")
            if control == "effort" and value.thinking.effort.strip():
                thinking = value.thinking.effort
            elif control == "budget_tokens" and value.thinking.budget_tokens > 0:
                if adapter != pb.INFERENCE_ADAPTER_ANTHROPIC_MESSAGES:
                    raise ValueError("token budgets require the Anthropic Messages adapter")
                thinking = value.thinking.budget_tokens
            else:
                raise ValueError("inference_target.thinking requires an effort or token budget")

        return cls(
            thinking=thinking,
            route_id=route_id,
            adapter=adapter,
            endpoint_url=endpoint_url,
            model_key=model_key,
            auth_scheme=auth_scheme,
            ephemeral_credential=credential,
            auth_header_name=header_name,
        )

    def request_headers(self, adapter_headers: dict[str, str] | None = None) -> dict[str, str]:
        """Apply the resolved auth without inferring policy from endpoint identity."""
        headers = {"content-type": "application/json"}
        for name, value in (adapter_headers or {}).items():
            headers[name] = value

        if self.auth_scheme == pb.INFERENCE_AUTH_SCHEME_NONE:
            return headers
        if self.auth_scheme == pb.INFERENCE_AUTH_SCHEME_BEARER:
            auth_name = "Authorization"
            auth_value = f"Bearer {self.ephemeral_credential}"
        else:
            auth_name = self.auth_header_name
            auth_value = self.ephemeral_credential

        occupied = {name.lower() for name in headers}
        if auth_name.lower() in occupied:
            raise ValueError("inference target auth header conflicts with adapter headers")
        headers[auth_name] = auth_value
        return headers


def target_from_spec(spec: Any, *, assignment: str) -> ResolvedInferenceTarget:
    if not spec.HasField("inference_target"):
        raise ValueError(f"{assignment} assignment is missing inference_target")
    return ResolvedInferenceTarget.from_proto(spec.inference_target)
