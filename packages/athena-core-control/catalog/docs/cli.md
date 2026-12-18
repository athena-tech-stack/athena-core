# CLI Reference

Install Athena, authenticate, list labs, and start interactive or headless compute endpoints.

## Installation

```bash
# Installs a versioned binary and activates ~/.local/bin/athena
curl -fsSL https://buildathena.dev/releases/install.sh | bash
```

## Commands

| Command | Description |
| --- | --- |
| `athena login` | Authenticate through the browser |
| `athena logout` | Clear local credentials |
| `athena whoami` | Show the authenticated account |
| `athena status [--path PATH]` | Show account and repository status |
| `athena sync [PATH ...]` | Bind workspaces and start a process endpoint |
| `athena runner start` | Start a Docker or Kubernetes endpoint |
| `athena labs` | List visible labs with their names, slugs, and IDs |

## athena sync

Binds git workspaces and serves them from a foreground process endpoint. Paths default to the current directory; stop the endpoint with `Ctrl+C`.

`--lab` joins a lab, `--pool` chooses a personal pool, and `--limit` defaults to `1`. Use `0` for authoring without a process backend, or `none` for unbounded process concurrency.

```bash
# Interactive
athena sync ~/training-repo ~/eval-repo \
  --lab my-lab --pool default --limit 2

# Headless; token selects lab and pool
athena sync /srv/training-repo \
  --compute-token "$ATHENA_COMPUTE_TOKEN" --limit none
```

Compute tokens select the lab and pool; do not combine them with `--lab`, `--pool`.

## athena runner start

Starts a token-enrolled endpoint. For Docker, pass `--backend docker` and `--limit N|none` to cap concurrency (default `1`).

```bash
athena runner start --compute-token "$ATHENA_COMPUTE_TOKEN" \
  --backend docker --limit 2

# The Kubernetes Helm chart supplies this generated configuration.
athena runner start --config /etc/athena/runner.yaml
```

Kubernetes installations are configured through the separate runner Helm chart. Its ConfigMap contains the server URL, stable installation UUID, namespace, GPU profiles, limits, and block-secret references. The enrollment token comes from `ATHENA_COMPUTE_TOKEN`. See [Kubernetes runner configuration](/docs/features/compute#kubernetes-runner-configuration). Docker inventory remains automatically discovered; see [Docker Runner Requirements](/docs/features/compute#docker-runner-requirements).
