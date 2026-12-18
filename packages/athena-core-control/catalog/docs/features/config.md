# Config

Athena uses Hydra for block configuration. Discovery resolves each block's `ConfigRef` into the exact composed mapping before a run is compiled.

<!-- slot:config-layers -->

## Repository Discovery (`athena.yaml`)

`athena.yaml` configures how Athena discovers blocks and inspectors in a repository—scan paths, exclusions, inspector roots, and scanner environments. Block configuration itself is declared directly on each block with `ConfigRef`.

```yaml
# athena.yaml
discovery:
  scan_paths:
    - athenalabs/blocks
  exclude_paths:
    - vendor
    - generated/client.py
  inspectors_paths:
    - athenalabs/inspectors
  scanners:
    python:
      interpreter: uv run python
      extensions: [".py"]
      startup_timeout_seconds: 600
      scan_timeout_seconds: 25
```

- Omitting `exclude_paths` applies defaults (`.venv`, `venv`, `__pycache__`, `node_modules`, `.tox`, caches, `build`, `dist`); setting `exclude_paths: []` scans all ordinary paths. `.git` and `.athena` are always excluded.
- `startup_timeout_seconds` defaults to **600**; `scan_timeout_seconds` defaults to **25**.

## Scanner Environments

By default, Python discovery runs on the host with `python`. To scan inside Docker, set `image` or a buildable `image_spec` under `discovery.scanners.python`:

```yaml
discovery:
  scanners:
    python:
      image: registry.example/research-discovery:v1
      interpreter: /opt/venv/bin/python
```

- The scanner image must include the Athena Python SDK and import dependencies outside `/athena/workspace`.
- For a buildable `image_spec` (`kind: dockerfile`, `platform`, `dockerfile`, `context`, `fingerprint_mode: context_digest`), build it via `athena_image_build(action="start", ...)` on an endpoint with Docker Buildx + registry push access (`timeout_seconds` defaults to **900**).
- Keep scanner build contexts focused (Dockerfile + lockfiles + `.dockerignore`) so unrelated code edits reuse the built image.

## Hydra ConfigRef

Blocks point at Hydra configs with `ConfigRef`. Discovery composes the config and passes the exact resulting mapping directly to your block as `ctx.config`.

```python
from athena import ConfigRef, block

@block(
    config=ConfigRef(
        search_path="athenalabs/configs/train",
        config_name="default",
        overrides=["optimizer=adam"],
    ),
)
def train(ctx):
    epochs = ctx.config["epochs"]
```

```yaml
# athenalabs/configs/train/default.yaml
defaults:
  - optimizer: adam
  - _self_

epochs: 100
batch_size: 64
```

`config_name` is relative to `search_path` and follows Hydra package semantics (nested directories in `config_name` appear as nested keys).

## Run Profiles {#run-profiles}

Reusable, lab-owned launch configuration, execution placement, and gate policy—kept separate from your workflow code.

<!-- slot:run-profile-layers -->

Saved profiles work well for settings shared across runs. Inline overrides can capture a single experiment, such as changing the batch size.

At launch you can omit the profile (server default), choose `None` (no profile gates; compiler defaults only), pick a saved profile—optionally layered with inline `overrides` where inline always wins—or pass a standalone inline `RunProfileSpec`. Profiles are **resolved and copied onto Runs at launch**, so editing or deleting a profile only affects future Runs, and creating a new Run Profile from an existing Run captures its full merged policy.

When layering inline `overrides` on a saved profile (`{"source": "saved", "profile_id": "...", "overrides": {...}}` or `RunProfileSelection.saved(profile_id, overrides=...)`):
- **`configOverrides` and `execution.overrides`** append after the saved profile's entries so inline rules apply last and win on colliding fields.
- **`execution.defaults`** deep-merge with inline keys winning.
- **`gatePolicy.gates`** merge by unique gate `name` (inline replaces a matching gate name in place and appends new names; set `budget: {remaining: "0"}` to disable a saved gate for one run).

This example shows the `document` for `athena_run_profile`. The tool uses ProtoJSON, including typed config values. You can also create profiles in **Compute** or through the API.

```json
{
  "configOverrides": [
    {
      "node": "train",
      "values": {
        "objectValue": {
          "fields": [{ "name": "batch_size", "value": { "integerDecimal": "64" } }]
        }
      }
    }
  ],
  "execution": {
    "defaults": {
      "pool": { "scope": "COMPUTE_POOL_SCOPE_PERSONAL", "name": "default" }
    },
    "overrides": [
      {
        "block": {
          "repoUrl": "github.com/acme/training",
          "blockKey": "src/train.py:train"
        },
        "pool": { "scope": "COMPUTE_POOL_SCOPE_LAB", "name": "gpu" }
      },
      { "node": "train", "resolution": { "mode": "RESOLUTION_MODE_EXECUTE" } },
      { "node": "sweep\\[[0-9]+\\]/evaluate", "placement": { "priority": 7 } }
    ]
  },
  "gatePolicy": { "gates": [] }
}
```

### Targeting & Precedence

Both `configOverrides` and `execution.overrides` select targets by either:
- **`block: {repoUrl, blockKey}`** — matches every invocation of that exact block across revisions, including dynamic and nested calls.
- **`node: <regex>`** — Rust regex matched against the full canonical node ID (e.g. `train` or `sweep\[[0-9]+\]/evaluate`; escape metacharacters for literal IDs).

Policies resolve per node in order: **platform defaults → profile defaults → matching overrides in document order**.
- Later entries override only supplied fields (`configOverrides` deep-merges objects and replaces arrays/scalars/nulls).
- Nodes resolve independently—a parent's pool, retry limit, timeout, or cache mode does not propagate to children. Put shared settings in `execution.defaults`.
- Edit YAML files directly to change defaults for every consumer; use a Run Profile override for single-run experiments.
- Admitted overrides and resolved configs are read-only in the **Config** tab and frozen for retries. Inspect the compiled result anytime in the Run's **Effective policies** view (frozen at launch).

### Retry Policy

Retries are split by cause and configured per Run Profile at launch:

| Setting | Default | Governs |
| --- | ---: | --- |
| `system_retry_limit` | `2` | Replacement execution after eligible infrastructure failures. |
| `block_retry_limit` | `0` | Rerunning a block after user-code failure (set explicitly per default or override). |
| `runner_reconnect_grace_s` | — | In-flight SDK request recovery (`ctx.athena`, etc.) without rerunning block code. |

- Each category consumes only its own allowance and keeps the same logical attempt ID.
- The DAG shows one combined retry count (hidden when zero); ask the agent to inspect a node's attempts for the system vs. block breakdown.
