from __future__ import annotations

import asyncio
import json
import socket
import ssl
import subprocess
from unittest.mock import AsyncMock

import httpcore
import httpx
import pytest
from test_turns import _anthropic_stream, _openai_stream

from athena_runtime_worker import inference_http
from athena_runtime_worker._pb import failure_pb, pb
from athena_runtime_worker.inference_targets import SUPPORTED_ADAPTERS, ResolvedInferenceTarget
from athena_runtime_worker.provider_errors import ProviderHttpError
from athena_runtime_worker.providers import SessionTurnRequest, get_session_backend
from athena_runtime_worker.turns import classify_provider_error

ORIGIN = "sampler.example.test"
PUBLIC_IP = "93.184.216.34"
PUBLIC_V6 = "2606:4700:4700::1111"


def _request(adapter, host=ORIGIN, scheme="https"):
    target = ResolvedInferenceTarget.from_proto(
        pb.InferenceTarget(
            route_id="sampler",
            adapter=adapter,
            model_key="sample-model",
            endpoint_url=f"{scheme}://{host}:8443/run/a%2Fb?step=1&step=2",
            auth_scheme=pb.INFERENCE_AUTH_SCHEME_HEADER,
            auth_header_name="X-Sampler-Key",
            ephemeral_credential="test-only",
        )
    )
    return SessionTurnRequest(
        target=target, system="sample", messages=[{"role": "user", "content": "hi"}], tools=[]
    )


def _resolve(monkeypatch, *answers):
    lookups = []

    async def resolve(host, port, **kwargs):
        lookups.append((host, port))
        return [
            (
                socket.AF_INET6 if ":" in ip else socket.AF_INET,
                socket.SOCK_STREAM,
                socket.IPPROTO_TCP,
                "",
                (ip, port),
            )
            for ip in answers
        ]

    monkeypatch.setattr(asyncio.get_running_loop(), "getaddrinfo", resolve)
    return lookups


@pytest.mark.parametrize("adapter", SUPPORTED_ADAPTERS)
@pytest.mark.parametrize(
    "blocked", ["10.0.0.1", "::ffff:127.0.0.1", "169.254.20.10", "100.64.0.1", "fd00::1", "2002::1"]
)
async def test_mixed_dns_answers_reject_before_any_connection(adapter, blocked, monkeypatch):
    request = _request(adapter)
    lookups = _resolve(monkeypatch, PUBLIC_IP, blocked)

    async def unexpected_connection(*args, **kwargs):
        pytest.fail("a forbidden DNS answer reached the socket boundary")

    monkeypatch.setattr(httpcore.AnyIOBackend, "connect_tcp", unexpected_connection)
    with pytest.raises(inference_http.InferenceDestinationError, match="public unicast") as exc:
        await get_session_backend(request.target).run_turn(request)
    failure = classify_provider_error(exc.value).failure
    assert failure.kind == failure_pb.FAILURE_KIND_FAILED_PRECONDITION
    assert not failure.retryable
    assert lookups == [(ORIGIN, 8443)]


async def test_failed_dials_advance_immediately_in_resolver_family_order(monkeypatch):
    other_v4 = "93.184.216.35"
    other_v6 = "2606:4700:4700::1001"
    lookups = _resolve(monkeypatch, PUBLIC_IP, other_v4, PUBLIC_V6, other_v6, PUBLIC_IP)
    dialed = []

    async def refuse(backend, host, **kwargs):
        dialed.append(host)
        raise httpcore.ConnectError("refused")

    monkeypatch.setattr(inference_http, "_HAPPY_EYEBALLS_DELAY", 30)
    monkeypatch.setattr(httpcore.AnyIOBackend, "connect_tcp", refuse)
    async with inference_http.inference_http_client(httpx.Timeout(1)) as client:
        with pytest.raises(httpx.ConnectError, match="refused"):
            await client.get(f"https://{ORIGIN}/")
    assert lookups == [(ORIGIN, 443)]
    assert dialed == [PUBLIC_IP, PUBLIC_V6, other_v4, other_v6]


@pytest.mark.parametrize("cancel", [False, True])
async def test_shared_deadline_and_cancellation_drain_all_dials(monkeypatch, cancel):
    _resolve(monkeypatch, PUBLIC_V6, PUBLIC_IP)
    monkeypatch.setattr(inference_http, "_HAPPY_EYEBALLS_DELAY", 0)
    started = asyncio.Event()
    attempts = []

    async def stall(backend, host, **kwargs):
        attempts.append(asyncio.current_task())
        if len(attempts) == 2:
            started.set()
        await asyncio.Future()

    monkeypatch.setattr(httpcore.AnyIOBackend, "connect_tcp", stall)
    async with inference_http.inference_http_client(httpx.Timeout(0.1)) as client:
        task = asyncio.create_task(client.get(f"https://{ORIGIN}/"))
        await asyncio.wait_for(started.wait(), timeout=1)
        if cancel:
            task.cancel()
        with pytest.raises(asyncio.CancelledError if cancel else httpx.ConnectTimeout):
            await asyncio.wait_for(task, timeout=1)
    assert all(attempt.cancelled() for attempt in attempts)


async def test_simultaneous_success_closes_only_the_losing_stream(monkeypatch):
    _resolve(monkeypatch, PUBLIC_V6, PUBLIC_IP)
    monkeypatch.setattr(inference_http, "_HAPPY_EYEBALLS_DELAY", 0)
    streams = [AsyncMock(spec=httpcore.AsyncNetworkStream) for _ in range(2)]
    ready = asyncio.Barrier(2)

    async def connect(backend, host, **kwargs):
        await ready.wait()
        return streams[0 if host == PUBLIC_V6 else 1]

    monkeypatch.setattr(httpcore.AnyIOBackend, "connect_tcp", connect)
    winner = await inference_http._PublicNetworkBackend().connect_tcp(ORIGIN, 443, timeout=1)
    streams.remove(winner)
    winner.aclose.assert_not_awaited()
    streams[0].aclose.assert_awaited_once()


@pytest.fixture(scope="module")
def tls_contexts(tmp_path_factory):
    path = tmp_path_factory.mktemp("inference-tls")
    key, cert = path / "server.key", path / "server.crt"
    subprocess.run(
        [
            "openssl",
            "req",
            "-newkey",
            "rsa:2048",
            "-nodes",
            "-x509",
            "-days",
            "1",
            "-subj",
            f"/CN={ORIGIN}",
            "-addext",
            f"subjectAltName=DNS:{ORIGIN}",
            "-keyout",
            str(key),
            "-out",
            str(cert),
        ],
        check=True,
        capture_output=True,
    )
    server = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    server.load_cert_chain(cert, key)
    return server, ssl.create_default_context(cafile=str(cert))


@pytest.mark.parametrize("adapter", SUPPORTED_ADAPTERS)
@pytest.mark.parametrize(
    "response_mode", ["success", "http", "redirect", "wrong_certificate", "stalled_ipv6"]
)
async def test_pinned_connection_preserves_request(
    adapter, response_mode, tls_contexts, monkeypatch
):
    server_tls, client_tls = tls_contexts
    observed_sni = []
    server_tls.set_servername_callback(lambda sock, host, ctx: observed_sni.append(host))
    received = []

    async def handler(reader, writer):
        head = await reader.readuntil(b"\r\n\r\n")
        line, *fields = head.decode().strip().split("\r\n")
        headers = httpx.Headers([field.split(": ", 1) for field in fields])
        body = await reader.readexactly(int(headers["content-length"]))
        received.append((line, headers, json.loads(body)))
        if response_mode == "redirect":
            writer.write(
                b"HTTP/1.1 307 Temporary Redirect\r\nLocation: https://redirect.example.test/\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
            )
        else:
            if adapter == pb.INFERENCE_ADAPTER_OPENAI_CHAT_COMPLETIONS:
                response = json.dumps(
                    {
                        "choices": [
                            {
                                "index": 0,
                                "message": {"role": "assistant", "content": "sample"},
                                "finish_reason": "stop",
                            }
                        ],
                        "usage": {"prompt_tokens": 8, "completion_tokens": 1},
                    }
                ).encode()
                content_type = "application/json"
            else:
                response = (
                    _anthropic_stream()
                    if adapter == pb.INFERENCE_ADAPTER_ANTHROPIC_MESSAGES
                    else _openai_stream()
                )
                content_type = "text/event-stream"
            writer.write(
                f"HTTP/1.1 200 OK\r\nContent-Type: {content_type}\r\nContent-Length: {len(response)}\r\nConnection: close\r\n\r\n".encode()
                + response
            )
        await writer.drain()
        writer.close()
        await writer.wait_closed()

    use_tls = response_mode != "http"
    server = await asyncio.start_server(
        handler, "127.0.0.1", 0, ssl=server_tls if use_tls else None
    )
    async with server:
        local_port = server.sockets[0].getsockname()[1]
        connect = httpcore.AnyIOBackend.connect_tcp
        dialed = []
        stalled = response_mode == "stalled_ipv6"
        cancelled = asyncio.Event()

        async def dial_fixture(backend, host, port, **kwargs):
            dialed.append((host, port))
            if stalled and host == PUBLIC_V6:
                try:
                    await asyncio.Future()
                finally:
                    cancelled.set()
            assert (host, port) == (PUBLIC_IP, 8443)
            return await connect(backend, "127.0.0.1", local_port, **kwargs)

        monkeypatch.setattr(httpcore.AnyIOBackend, "connect_tcp", dial_fixture)
        transport = inference_http.PublicInferenceTransport(verify=client_tls)
        monkeypatch.setattr(inference_http, "PublicInferenceTransport", lambda: transport)
        monkeypatch.setenv("HTTPS_PROXY", "http://proxy.example.test:3128")
        ipv6 = [f"2606:4700:4700::{n:x}" for n in range(0x1111, 0x1119)] if stalled else []
        lookups = _resolve(monkeypatch, *ipv6, PUBLIC_IP)
        host = "different.example.test" if response_mode == "wrong_certificate" else ORIGIN
        request = _request(adapter, host, "https" if use_tls else "http")
        request.stream = adapter != pb.INFERENCE_ADAPTER_OPENAI_CHAT_COMPLETIONS
        backend = get_session_backend(request.target)
        if response_mode == "wrong_certificate":
            with pytest.raises(httpx.ConnectError, match="CERTIFICATE_VERIFY_FAILED"):
                await backend.run_turn(request)
            assert received == []
            assert lookups == [(host, 8443)]
            assert dialed == [(PUBLIC_IP, 8443)]
            assert observed_sni == [host]
            return
        if response_mode == "redirect":
            with pytest.raises(ProviderHttpError) as error:
                await backend.run_turn(request)
            assert error.value.status_code == 307
        else:
            result = await asyncio.wait_for(backend.run_turn(request), timeout=3)
            assert result.disposition == "complete"
            assert result.content
    assert lookups == [(ORIGIN, 8443)]
    assert dialed == ([(PUBLIC_V6, 8443)] if stalled else []) + [(PUBLIC_IP, 8443)]
    assert cancelled.is_set() == stalled
    assert observed_sni == ([ORIGIN] if use_tls else [])
    [(line, headers, body)] = received
    assert line == "POST /run/a%2Fb?step=1&step=2 HTTP/1.1"
    assert headers["host"] == f"{ORIGIN}:8443"
    assert headers["x-sampler-key"] == "test-only"
    assert body["model"] == "sample-model"


@pytest.mark.parametrize(
    "header",
    [
        "HOST",
        "Connection",
        "X-Forwarded-Host",
        "Proxy-Authorization",
        "Content-Encoding",
        "Metadata-Flavor",
    ],
)
def test_custom_credentials_cannot_control_transport(header):
    with pytest.raises(ValueError, match="reserved"):
        ResolvedInferenceTarget.from_proto(
            pb.InferenceTarget(
                route_id="test",
                adapter=SUPPORTED_ADAPTERS[0],
                model_key="model",
                endpoint_url=f"https://{ORIGIN}",
                auth_scheme=pb.INFERENCE_AUTH_SCHEME_HEADER,
                auth_header_name=header,
                ephemeral_credential="fixture",
            )
        )
