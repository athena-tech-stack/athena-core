# Compute

Run blocks across process, Docker, and Kubernetes backends. Athena routes work through durable compute pools and live endpoints, matching each node's resource requirements to available capacity.

<!-- slot:multi-machine-topology -->

Compute pools are durable placement targets. Each endpoint is one tile, and its process, Docker, or Kubernetes backends are nested inside it.

A process endpoint uses the host environment. Docker runs blocks in containers on a runner host. Kubernetes schedules them as Jobs across a cluster.

## Interactive & Headless Endpoints

- **`athena sync`** — enrolls an interactive repository endpoint in a personal compute pool (with a process backend).
- **`athena runner start`** — enrolls a headless Docker endpoint using a compute token (which determines its lab and pool).
- **`athena-runner` Helm chart** — installs a Kubernetes endpoint with a stable `installationId` and one active supervisor.

```bash
# Interactive repository endpoint
athena sync --lab my-lab --pool default --limit 1

# Headless Docker endpoint
athena runner start --compute-token "$ATHENA_COMPUTE_TOKEN" \
  --backend docker --limit 2
```

## Docker Runner Requirements {#docker-runner-requirements}

Athena discovers Docker capacity automatically from the Docker CLI environment: CPU/RAM via `docker info` and NVIDIA GPU UUIDs, classes, and VRAM via `nvidia-smi`.

- Install the Docker CLI on `PATH` connected to a running local engine (`unix://` socket or loopback `tcp://` with explicit port; use `DOCKER_HOST`, `DOCKER_CONTEXT`, and `DOCKER_CONFIG`).
- For GPU work, install NVIDIA drivers and the **NVIDIA Container Toolkit**.
- `shared_memory` configures `/dev/shm` via `--shm-size`.
- Use pullable images with dependencies outside `/athena/workspace`, and expose Athena through a public HTTPS endpoint reachable from the containers.

## Kubernetes runner configuration {#kubernetes-runner-configuration}

Install the separate `athena-runner` Helm chart (Core or Hosted). Helm values are the operator's configuration surface—set `serverUrl`, a stable `installationId` UUID, and a Kubernetes Secret holding the compute enrollment token. Athena supplies the release-matched code materializer automatically.

```yaml
serverUrl: https://athena.example.com
installationId: "00000000-0000-4000-8000-000000000001"
computeCredential:
  secretName: athena-compute-enrollment
  secretKey: token
acceleratorProfiles:
  - name: l4
    accelerator_class: nvidia-l4
    gpu_memory: 20Gi
    resource_name: nvidia.com/gpu
    node_selector:
      cloud.google.com/gke-accelerator: nvidia-l4
    tolerations:
      - key: nvidia.com/gpu
        operator: Exists
        effect: NoSchedule
    default: true
workers:
  env:
    - name: LOG_LEVEL
      value: info
  blockSecrets:
    DB_PASSWORD:
      name: database
      key: password
      asEnv: DB_PASSWORD
    SERVICE_ACCOUNT:
      name: service-account
      key: credentials.json
      mountPath: /etc/application/credentials.json
  configFiles:
    - name: application
      key: settings.yaml
      mountPath: /etc/application/settings.yaml
```

- **Supervision:** Shutdown leaves healthy Jobs running; a replacement supervisor adopts them under the same dispatch.
- **Secrets & config:** `workers.blockSecrets` binds declared block secrets (`ctx.secrets["DB_PASSWORD"]`) directly to Kubernetes Secrets in the runner namespace (no Secret values pass through Helm or the runner; `asEnv` and `mountPath` are supported). `workers.env` and `workers.configFiles` inject ConfigMap/literal defaults. Each dispatch freezes its config references.

## Cross-Machine Execution

<!-- slot:multi-machine-dag -->

Select pools and backends in a [Run Profile](/docs/features/config#run-profiles):

```yaml
execution:
  defaults:
    placement:
      backends:
        backends: [EXECUTION_BACKEND_DOCKER, EXECUTION_BACKEND_KUBERNETES]
  overrides:
    - node: train
      resolution:
        mode: RESOLUTION_MODE_EXECUTE
```

Managed outputs hydrate automatically across endpoints; external artifacts stay URI references. Cache keys are machine-agnostic—they depend strictly on revision, node, config, inputs, and upstream cache identity.
