#!/usr/bin/env python3
"""Prepare a trusted, loopback-only Caddy ingress for dev and qualification.

Only the public listener uses TLS. The Rust edge remains an HTTP/H2C upstream,
just as it does behind the production load balancer. No verification bypasses
or worker-specific transport modes are needed.
"""

from __future__ import annotations

import argparse
import json
import os
import shlex
import ssl
import subprocess
from pathlib import Path


def prepare(
    directory: Path,
    *,
    port: int,
    upstream: str,
    certificate: Path | None = None,
    key: Path | None = None,
    ca: Path | None = None,
) -> dict[str, str]:
    directory = directory.resolve()
    directory.mkdir(parents=True, exist_ok=True, mode=0o700)
    if certificate is None:
        ca = directory / "ca.pem"
        ca_key = directory / "ca-key.pem"
        certificate = directory / "localhost.pem"
        key = directory / "localhost-key.pem"
        extensions = directory / "localhost.ext"
        extensions.write_text(
            "subjectAltName=DNS:localhost,IP:127.0.0.1,IP:::1\n"
            "basicConstraints=critical,CA:FALSE\n"
            "keyUsage=critical,digitalSignature,keyEncipherment\n"
            "extendedKeyUsage=serverAuth\n"
        )
        commands = [
            [
                "req",
                "-x509",
                "-newkey",
                "rsa:2048",
                "-nodes",
                "-days",
                "2",
                "-keyout",
                str(ca_key),
                "-out",
                str(ca),
                "-subj",
                "/CN=Athena local qualification CA",
                "-addext",
                "basicConstraints=critical,CA:TRUE",
                "-addext",
                "keyUsage=critical,keyCertSign,cRLSign",
            ],
            [
                "req",
                "-new",
                "-newkey",
                "rsa:2048",
                "-nodes",
                "-keyout",
                str(key),
                "-out",
                str(directory / "localhost.csr"),
                "-subj",
                "/CN=localhost",
            ],
            [
                "x509",
                "-req",
                "-in",
                str(directory / "localhost.csr"),
                "-CA",
                str(ca),
                "-CAkey",
                str(ca_key),
                "-CAcreateserial",
                "-days",
                "2",
                "-extfile",
                str(extensions),
                "-out",
                str(certificate),
            ],
        ]
        for command in commands:
            subprocess.run(["openssl", *command], check=True, capture_output=True)
        ca_key.chmod(0o600)
        key.chmod(0o600)
    elif key is None or ca is None:
        raise ValueError("certificate, key, and CA must be supplied together")

    # Keep public roots too: these clients also fetch packages and object-store URLs.
    roots = ssl.create_default_context().get_ca_certs(binary_form=True)
    bundle = directory / "trust.pem"
    bundle.write_text("".join(ssl.DER_cert_to_PEM_cert(root) for root in roots) + ca.read_text())
    trust = {
        name: str(bundle)
        for name in (
            "SSL_CERT_FILE",
            "GRPC_DEFAULT_SSL_ROOTS_FILE_PATH",
            "CURL_CA_BUNDLE",
            "REQUESTS_CA_BUNDLE",
            "NODE_EXTRA_CA_CERTS",
        )
    }
    (directory / "trust.env").write_text(
        "".join(f"export {name}={shlex.quote(value)}\n" for name, value in trust.items())
    )

    def proxy(versions: list[str]) -> dict:
        return {
            "handler": "reverse_proxy",
            "upstreams": [{"dial": upstream}],
            "transport": {"protocol": "http", "versions": versions},
        }

    config = {
        "admin": {"disabled": True},
        "apps": {
            "tls": {
                "certificates": {
                    "load_files": [
                        {
                            "certificate": str(certificate.resolve()),
                            "key": str(key.resolve()),
                        }
                    ]
                }
            },
            "http": {
                "servers": {
                    "local": {
                        "listen": [f"127.0.0.1:{port}"],
                        # The web and inspector origins proxy this ingress. Do not
                        # advertise its port as their HTTP/3 alternative service.
                        "protocols": ["h1", "h2"],
                        "automatic_https": {"disable": True},
                        "tls_connection_policies": [{}],
                        "routes": [
                            {
                                "match": [{"header": {"Content-Type": ["application/grpc*"]}}],
                                "handle": [proxy(["h2c"])],
                                "terminal": True,
                            },
                            {"handle": [proxy(["1.1"])], "terminal": True},
                        ],
                    }
                }
            },
        },
    }
    (directory / "caddy.json").write_text(json.dumps(config, indent=2) + "\n")
    return trust


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--directory", type=Path, required=True)
    parser.add_argument("--port", type=int, required=True)
    parser.add_argument("--upstream", required=True)
    parser.add_argument("--certificate", type=Path)
    parser.add_argument("--key", type=Path)
    parser.add_argument("--ca", type=Path)
    args = parser.parse_args()
    os.umask(0o077)
    prepare(**vars(args))


if __name__ == "__main__":
    main()
