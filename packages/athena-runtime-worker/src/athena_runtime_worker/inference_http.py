"""Connect inference requests only to vetted public addresses."""

from __future__ import annotations

import asyncio
import ipaddress
import socket
import ssl
from collections import deque
from collections.abc import Iterable
from itertools import zip_longest

import httpcore
import httpx

# Transition mechanisms may tunnel to a different IPv4 destination. Older Python
# runtimes also classify some IANA special-purpose ranges as globally reachable.
_SPECIAL = tuple(
    map(
        ipaddress.ip_network,
        (
            "192.0.0.0/24",
            "192.88.99.0/24",
            "2001::/23",
            "2001:db8::/32",
            "2002::/16",
            "3fff::/20",
        ),
    )
)
_HAPPY_EYEBALLS_DELAY = 0.25
_V6_UNICAST = ipaddress.IPv6Network("2000::/3")


class InferenceDestinationError(ValueError):
    """The requested connection violates the inference egress policy."""


def _public_address(value: str) -> str:
    address = ipaddress.ip_address(value)
    if isinstance(address, ipaddress.IPv6Address):
        if address.scope_id is not None:
            raise InferenceDestinationError("Scoped inference address is forbidden")
        address = address.ipv4_mapped or address
    if (
        not address.is_global
        or address.is_multicast
        or address.is_reserved
        or isinstance(address, ipaddress.IPv6Address)
        and address not in _V6_UNICAST
        or any(address in network for network in _SPECIAL)
    ):
        raise InferenceDestinationError("Inference destination must be a public unicast address")
    return str(address)


def _interleave_addresses(answers: Iterable[str]) -> deque[str]:
    """Validate every answer and alternate families in resolver preference order."""
    families: dict[bool, list[str]] = {}
    for address in dict.fromkeys(_public_address(answer) for answer in answers):
        families.setdefault(":" in address, []).append(address)
    return deque(ip for pair in zip_longest(*families.values()) for ip in pair if ip is not None)


class _PublicNetworkBackend(httpcore.AnyIOBackend):
    """Race only vetted TCP connections. HTTPcore handles TLS and HTTP on the winner."""

    async def connect_tcp(
        self,
        host: str,
        port: int,
        timeout: float | None = None,
        local_address: str | None = None,
        socket_options: Iterable[httpcore.SOCKET_OPTION] | None = None,
    ) -> httpcore.AsyncNetworkStream:
        try:
            async with asyncio.timeout(timeout):
                records = await asyncio.get_running_loop().getaddrinfo(
                    host, port, type=socket.SOCK_STREAM, proto=socket.IPPROTO_TCP
                )
                addresses = _interleave_addresses(record[4][0] for record in records)
                return await self._race(addresses, port, local_address, socket_options)
        except TimeoutError as exc:
            raise httpcore.ConnectTimeout("Inference connection timed out") from exc
        except OSError as exc:
            raise httpcore.ConnectError("Inference DNS resolution failed") from exc

    async def _race(
        self,
        addresses: deque[str],
        port: int,
        local_address: str | None,
        socket_options: Iterable[httpcore.SOCKET_OPTION] | None,
    ) -> httpcore.AsyncNetworkStream:
        dial = super().connect_tcp
        options = tuple(socket_options or ())
        connected: list[httpcore.AsyncNetworkStream] = []
        last_error: httpcore.ConnectError | httpcore.ConnectTimeout = httpcore.ConnectError(
            "Inference DNS returned no addresses"
        )

        async def attempt(ip: str) -> None:
            nonlocal last_error
            try:
                stream = await dial(
                    host=ip, port=port, local_address=local_address, socket_options=options
                )
            except (httpcore.ConnectError, httpcore.ConnectTimeout) as exc:
                last_error = exc
            else:
                connected.append(stream)

        pending: set[asyncio.Task[None]] = set()
        try:
            async with asyncio.TaskGroup() as group:
                while addresses or pending:
                    if addresses:
                        pending.add(group.create_task(attempt(addresses.popleft())))
                    # Start the next dial immediately on failure, or after a short head start.
                    _, pending = await asyncio.wait(
                        pending,
                        timeout=_HAPPY_EYEBALLS_DELAY if addresses else None,
                        return_when=asyncio.FIRST_COMPLETED,
                    )
                    if connected:
                        for task in pending:
                            task.cancel()
                        break
            if not connected:
                raise last_error
            # More than one dial can succeed before cancellation reaches the others.
            while len(connected) > 1:
                await connected.pop().aclose()
            return connected.pop()
        finally:
            # A caller can cancel after a dial succeeds but before ownership transfers.
            for stream in connected:
                await stream.aclose()


class PublicInferenceTransport(httpx.AsyncHTTPTransport):
    """Keep the original HTTP authority and TLS identity while pinning at TCP connect."""

    def __init__(self, *, verify: ssl.SSLContext | None = None) -> None:
        # HTTPX has no network_backend parameter. Keep its request and error adapters.
        self._pool = httpcore.AsyncConnectionPool(
            ssl_context=verify or httpx.create_ssl_context(trust_env=False),
            network_backend=_PublicNetworkBackend(),
            max_keepalive_connections=0,
        )

    async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
        if request.url.scheme not in {"http", "https"} or not request.url.host:
            raise InferenceDestinationError("Inference requires an absolute HTTP(S) URL")
        if request.headers.get("host") != request.url.netloc.decode("ascii"):
            raise InferenceDestinationError("Inference Host must match the endpoint authority")
        if request.url.port == 0:
            raise InferenceDestinationError("Inference port must be nonzero")
        request.extensions["sni_hostname"] = request.url.raw_host.decode("ascii")
        return await super().handle_async_request(request)


def inference_http_client(
    timeout: httpx.Timeout,
    *,
    transport: httpx.AsyncBaseTransport | None = None,
) -> httpx.AsyncClient:
    return httpx.AsyncClient(
        timeout=timeout,
        transport=transport or PublicInferenceTransport(),
        trust_env=False,
        follow_redirects=False,
    )
