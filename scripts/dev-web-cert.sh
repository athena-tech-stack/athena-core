#!/usr/bin/env bash
# One-time trusted HTTPS setup for the local app and isolated inspector origin.
set -euo pipefail
repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
if ! command -v mkcert >/dev/null 2>&1; then
  echo 'Install mkcert first: https://github.com/FiloSottile/mkcert#installation' >&2
  exit 1
fi
mkcert -install
umask 077
mkdir -p "${repo_root}/.cache/dev-tls"
mkcert -cert-file "${repo_root}/.cache/dev-tls/localhost.pem" \
  -key-file "${repo_root}/.cache/dev-tls/localhost-key.pem" localhost 127.0.0.1 ::1
cp "$(mkcert -CAROOT)/rootCA.pem" "${repo_root}/.cache/dev-tls/rootCA.pem"
python3 "${repo_root}/scripts/local_tls.py" --directory "${repo_root}/.cache/dev-tls" \
  --port 8000 --upstream 127.0.0.1:50101 \
  --certificate "${repo_root}/.cache/dev-tls/localhost.pem" \
  --key "${repo_root}/.cache/dev-tls/localhost-key.pem" \
  --ca "${repo_root}/.cache/dev-tls/rootCA.pem"
echo "Before running local clients: source ${repo_root}/.cache/dev-tls/trust.env"
