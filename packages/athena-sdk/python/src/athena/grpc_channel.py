"""Canonical native-gRPC channel construction for Athena API URLs."""

from __future__ import annotations

from urllib.parse import urlsplit

import grpc


def grpc_channel_for_http_url(
    api_url: str,
    *,
    field_name: str = "Athena API URL",
) -> grpc.aio.Channel:
    """Create a caller-owned native gRPC channel for one HTTP(S) authority."""

    parsed = urlsplit(api_url)
    if parsed.scheme not in {"http", "https"}:
        raise ValueError(f"{field_name} must use http or https")
    if parsed.username is not None or parsed.password is not None:
        raise ValueError(f"{field_name} must not contain embedded credentials")
    if not parsed.hostname:
        raise ValueError(f"{field_name} must include a host")
    if parsed.query or parsed.fragment:
        raise ValueError(f"{field_name} must not contain a query or fragment")
    try:
        port = parsed.port
    except ValueError as exc:
        raise ValueError(f"{field_name} contains an invalid port") from exc

    hostname = parsed.hostname
    target_host = f"[{hostname}]" if ":" in hostname else hostname
    target = f"{target_host}:{port or (443 if parsed.scheme == 'https' else 80)}"
    if parsed.scheme == "http":
        return grpc.aio.insecure_channel(target)
    return grpc.aio.secure_channel(target, grpc.ssl_channel_credentials())
