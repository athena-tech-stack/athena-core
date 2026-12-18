# Athena External Documentation

<!-- Generated from canonical Markdown documentation. Do not edit. -->

Use this reference to operate Athena from an external coding agent. Tool schemas come from the connected server. Load athena:operating-guide for shared operating guidance, athena:python-sdk-reference for exact Python SDK signatures and types (excluded here), and the inspector skills when authoring inspectors.

Source: https://buildathena.dev/docs/features/mcp

# Sessions & MCP

Connect your coding agent (Claude Code, Codex, Cursor, or any MCP client) to Athena to inspect runs, edit synced repositories, manage workflows, or delegate long-running work to Athena's managed agents.

## Connect

Add a remote Streamable HTTP MCP server named `athenalabs`:

```text
https://buildathena.dev/mcp
```

- **Personal access:** Follow browser sign-in to authorize the client. Manage or revoke credentials under **Settings → MCP**.
- **Lab-scoped automation:** Issue a role-bound bearer token under **Lab Settings → MCP connections** targeting `/mcp/labs/{lab_id}`.
- **Self-hosted:** Append `/mcp` to your deployment's public control API URL.

## First Steps

Once connected, ask your coding agent to load Athena's skills and discover your workspace:

> **Prompt**
>
> Load `athena:external-documentation` and `athena:operating-guide` via `athena_skill`, then find my lab and active Session.

From there, your agent has two modes:

| Mode | Tools | Best for |
| --- | --- | --- |
| **Direct tools** | `athena_run_plan`, `athena_repo`, `athena_artifact`, `athena_python`, `exec_command`, `athena_inspector` | Immediate edits, Python SDK/analysis cells, run launches, log/metric queries, and repo ops — invokes **no Athena model**. |
| **Managed Agents** | `athena_agent_control`, `athena_agent_get` | Event-driven work that sleeps while runs execute, wakes on [Gates](https://buildathena.dev/docs/features/gates), and scales across candidate branches. |

## Common Workflows

### Plan and launch runs

- **Immediate launch:** `athena_run_plan(action="prepare_and_start", ...)` checkpoints dirty edits, discovers, publishes, validates, and starts the Run in one step.
- **Staged / gated launch:** `athena_run_plan(action="create", ...)` keeps downstream Runs in `created` so a [gate control](https://buildathena.dev/docs/features/gates) can start them automatically once prerequisites pass.
- **Cleanup:** `athena_run_control(action="kill", ...)` stops a running job; `action="delete"` removes a completed or failed Run once policies settle.

### Branches, sessions, and compute

- **Branch from any published commit:** `athena_repo(action="create_branch", ...)` creates a candidate branch from a Run's exact commit or published branch without touching origin until you publish.
- **Prepare before editing:** After `athena_session(action="create", ...)` or `athena_session_repo(action="add", ...)`, run `athena_session(action="prepare", ...)` so checkouts are ready on your authoring pool.
- **Abandon finished branches:** Archive the finished candidate Session (`athena_session(action="archive", ...)`), then call `athena_repo(action="retire_branch", ...)` to clean up managed worktrees safely.
- **Compute** — Inspect endpoints with `athena_compute` (`daemons` / `summary`) and manage pools with `athena_compute_pool`.

### Notes, lab roles, and samplers

- **Shared lab notes:** Use `athena_note` to record substantive findings, decisions, and open questions linked to runs and artifacts — skip routine bookkeeping or raw tool logs.
- **Custom lab roles (external MCP only):** Use `athena_lab_role` (`list`, `get`, `create`, `update`, `delete`) to inspect or manage custom Lab Roles through the same RBAC store and audit log as Lab Settings. On `/mcp/labs/{lab_id}`, `athena_lab_role` is advertised only to credentials granting `lab.roles.view` / `lab.roles.manage`. Mutations enforce strict subset attenuation (a caller can never grant actions outside its own effective role) and forbid a scoped credential from modifying or deleting its own bound custom role.
- **Experiment inference endpoints:** Register a custom sampler for a lab with `athena_model_connection(action="register", ...)` and retire it with `action="disable"`.

---

Source: https://buildathena.dev/docs/setup

# Getting Started

Set up Athena in your project in under 5 minutes.

## Prerequisites

- An AthenaLabs account
- A git repository for your project

## 1. Install Athena

Install the Athena CLI, which starts compute endpoint processes for authoring and execution.

```bash
curl -fsSL https://buildathena.dev/releases/install.sh | bash
```

## 2. Connect Your Lab

Run `athena sync` from a git repo to authenticate, bind the workspace to a lab, and start an interactive compute endpoint process.

```bash
cd your-project
athena sync
```

### Advanced: multiple repos & machines

One `athena sync` process can serve several repos. More endpoints can join the lab; each appears once, with its process, Docker, or Kubernetes backends nested beneath it.

```bash
# One interactive endpoint, two repos, one personal compute pool
athena sync ~/training-repo ~/eval-repo \
  --pool default \
  --limit 2

# Another interactive endpoint joining the same lab
cd ~/metrics-repo
athena sync --lab my-lab --pool metrics --limit 1

# Headless Docker endpoint; the compute token determines lab and pool
athena runner start --compute-token "$ATHENA_COMPUTE_TOKEN" --backend docker=none --limit none
```

The connected lab keeps repositories and compute backends grouped by endpoint:

- `personal/default` serves `training-repo`, `eval-repo`, and a process backend.
- `personal/metrics` serves `metrics-repo` and a process backend.
- `lab/gpu` provides a Docker backend.

## 3. Build Your Workflow

You can work with an agent of your choice to build workflows. For example:

> **Example request**
>
> Download the CelebA dataset, train a convolutional VAE for 100 epochs with a latent dim of 256, then evaluate reconstruction loss and FID on the test split.

The workflow connects three blocks:

```python
from athena import workflow

@workflow(name="TrainAndEvaluate")
def train_and_evaluate():
    data = download_data()
    trained = train_vae(data=data.output("data"))
    evaluated = evaluate(checkpoint=trained.output("checkpoint"))
    return {"report": evaluated.output("report")}
```

Each node is defined by a Python block:

```python
from athena import BlockContext, BlockEnvironment, ConfigRef, ResourceSpec, block

@block(
    name="TrainVAE",
    outputs=["checkpoint", "samples"],
    config=ConfigRef(
        search_path="athenalabs/configs/train_vae",
        config_name="default",
    ),
    environment=BlockEnvironment(
        backends=["docker"],
        image="us-docker.pkg.dev/acme/athena/train-vae:sha",
        resources=ResourceSpec(cpu="4", memory="16Gi", gpu=1),
    ),
)
async def train_vae(ctx: BlockContext, data) -> dict:
    epochs = int(ctx.config.get("epochs", 100))

    for epoch in range(epochs):
        loss = train_epoch(model, data)
        await ctx.emit_metric("loss", loss, step=epoch)
        await ctx.emit_progress(epoch + 1, epochs)

    return {
        "checkpoint": model.state_dict(),
        "samples": samples,
    }
```

## 4. Run Your Workflow

Workflows can be launched and managed from the web UI or by an agent.

---

Source: https://buildathena.dev/docs/cli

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

Kubernetes installations are configured through the separate runner Helm chart. Its ConfigMap contains the server URL, stable installation UUID, namespace, GPU profiles, limits, and block-secret references. The enrollment token comes from `ATHENA_COMPUTE_TOKEN`. See [Kubernetes runner configuration](https://buildathena.dev/docs/features/compute#kubernetes-runner-configuration). Docker inventory remains automatically discovered; see [Docker Runner Requirements](https://buildathena.dev/docs/features/compute#docker-runner-requirements).

---

Source: https://buildathena.dev/docs/self-hosting

# Self-hosting Athena

Athena Core runs the application, agent runtime, workflow orchestration, and web UI on your infrastructure. You operate its database, object storage, credentials, and compute. Athena Cloud manages the application for you and connects to your compute.

## Choose an installation

| Installation | Includes | You provide |
| --- | --- | --- |
| [Docker Compose](https://buildathena.dev/docs/self-hosting/docker) | Core, PostgreSQL, S3-compatible storage, optional HTTPS proxy | One machine with Docker |
| [Kubernetes](https://buildathena.dev/docs/self-hosting/kubernetes) | Core chart and a separate runner chart | Cluster, PostgreSQL, object storage, HTTPS ingress |

The same Python SDK and daemon work with Core and Cloud. Point `athena sync --server <url>` at your installation to connect repositories and compute.

## Releases

Each release binds the Core image, daemon binaries, SDK, Compose bundle, and Helm charts to one source revision. Deployment packages pin their image digests. Use matching release components: endpoint and worker protocols require exact agreement.

---

Source: https://buildathena.dev/docs/self-hosting/docker

# Core with Docker Compose

Run Athena Core on one machine with Docker Compose, PostgreSQL, and S3-compatible storage.

## Download

Download the Compose archive above. Replace `VERSION` below with its release version, then unpack it:

```bash
tar -xzf core-compose-VERSION.tar.gz
cd athena-core-compose-VERSION
cp .env.core.example .env.core
```

## Configure and start

Replace every `CHANGE_ME` value in `.env.core`.

```bash
docker compose --env-file .env.core config --quiet
docker compose --env-file .env.core pull
docker compose --env-file .env.core up -d --wait
docker compose --env-file .env.core ps
```

The web UI is available at `http://localhost:8000` or your configured Core URL.

The bundled `README.md` covers HTTPS and remote access.

## Connect a repository

Connect your repository using the matching Athena CLI release:

```bash
athena sync --server http://localhost:8000
```

Use your configured HTTPS URL when Core is exposed remotely. Keep `sync` running for repository discovery and local compute.

---

Source: https://buildathena.dev/docs/self-hosting/kubernetes

# Core on Kubernetes

The Core chart runs Athena. The optional runner chart executes workflow blocks on Kubernetes.

## Download

Download the Core chart and, if you need Kubernetes compute, the runner chart. Replace `VERSION` below with the release version shown above.

## Prepare Core

You need a Kubernetes cluster, Helm, PostgreSQL, object storage, and HTTPS ingress. Unpack the chart and copy its installation example:

```bash
tar -xzf core-chart-VERSION.tgz
cp athena-core/values.example.yaml core-values.yaml
```

Set database and storage settings, public URLs, and `secretName` in `core-values.yaml`. Create the Kubernetes Secret described in `athena-core/README.md`.

```bash
helm upgrade --install athena-core ./athena-core \
  --namespace athena-core --create-namespace \
  --values ./core-values.yaml \
  --wait --timeout 20m
```

Attach HTTPS ingress to the chart's Service and check `/health/ready` before connecting compute.

## Add Kubernetes compute

Unpack the runner chart and copy its example:

```bash
tar -xzf runner-chart-VERSION.tgz
cp athena-runner/values.example.yaml runner-values.yaml
```

Create a compute identity in your Athena lab and put its enrollment token in a Kubernetes Secret. Set `serverUrl`, the enrollment Secret reference, and an `installationId` UUID in `runner-values.yaml`. Keep that installation ID across Pod replacements. Follow `athena-runner/README.md` for enrollment, registry credentials, and worker configuration.

```bash
helm upgrade --install compute ./athena-runner \
  --namespace athena-compute --create-namespace \
  --values ./runner-values.yaml --wait
```

## Maintain the installation

Use matching Core, runner, and SDK releases. See `athena-core/README.md` for maintenance and recovery.

---

Source: https://buildathena.dev/docs/sdk

# Python SDK

The Athena SDK provides Python types and utilities for building blocks.

## Compatibility

The Python SDK requires Python 3.11 or later. The standalone `athena` CLI ships as a self-contained binary with no Python dependency.

## Runtime and External Resources

Inside an executing block, Athena injects `ctx.athena` for repos, sessions, private Agents, workflows, and durable Runs, along with `await ctx.pause(reason=..., input_schema=...)` for cooperative human-in-the-loop checkpoints.

```python
# Child blocks and workflows are invoked directly
result = await child(input=value)

# Athena allocates replay identities automatically for every child call
```

Outside a block, connect with a Lab (`ath_lab_...`) or Team (`ath_team_...`) API key via `AthenaClient.connect(...)` (defaults to `ATHENA_API_KEY` and `ATHENA_API_URL`):

```python
from athena import AthenaClient

async with await AthenaClient.connect(lab_id="...") as client:
    runs_page = await client.runs.list(limit=20)
    run_id = runs_page.runs[0].id
    notes = await client.notes.list()
    artifacts = await client.artifacts.list(run_id=run_id)
    series = await client.metrics.series(run_ids=[run_id])
```

- Use `client.lab(lab_id)` to switch labs on a Team API key, and `client.labs`, `client.notes`, `client.artifacts`, `client.metrics`, `client.runs`, `client.run_profiles`, `client.sessions`, `client.agents`, `client.repos`, and `client.inference` to query and manage resources (`client.labs`, `client.identity`, and `client.lab(lab_id)` are external-only).
- Both external and in-block `Run` handles support `pause()`, `resume(expected_review_id=snapshot.pause_review_id, input=...)`, `kill()`, `kill_nodes(...)`, `release_held_nodes(nodes, expected_review_ids={n: snapshot.held_review_ids[n] for n in nodes}, input=...)`, `events(...)`, `watch_events(...)`, `runs.list(...)`, `run.fail(...)`, `run.delete()`, and runtime overlay gate operations (`create_gate`, `list_gates`, `get_gate`, `set_gate_budget`, `retire_gate`, `list_gate_firings`).

## Installation

For a new project, install the latest published SDK through the project's package manager and record the dependency and lockfile. With pip:

```bash
pip install buildathena-sdk
```

Once installed, import it in your blocks:

```python
from athena import block, BlockContext, ArtifactRef
```

The generated reference describes the current SDK; check installed API availability. Preserve working pins and lockfiles for ordinary edits; upgrade for a needed API, compatibility fix, or user request.

## Waiting and forwarding outputs

Block calls, workflow calls, and independent Runs use `.output(name)` to select
named outputs. During static workflow construction, use the same selector to
connect nodes and return workflow outputs.

| Intent | Block or workflow call | Run |
| --- | --- | --- |
| Observe terminal status without loading values | `await call.wait()` | `await run.wait()` |
| Load all outputs after success | `await call` | `await run` |
| Load one output | `await call.output("x")` | `await run.output("x")` |
| Forward one output as an input without loading it | `call.output("x")` | `run.output("x")` |

Awaiting a whole call or Run returns an immutable mapping of loaded outputs.
Use `.output("x")` on handles before awaiting, and `outputs["x"]` after `outputs = await call` or `outputs = await run`.

Inside a block, returning `{"x": child.output("x")}` without awaiting the child
expands that deferred block or workflow call into the current Run's graph.

Status waits return failed or killed snapshots; value-loading awaits raise on those outcomes.
Forwarding waits for the producer to succeed before resolving its output identity. References
can appear inside input lists and dictionaries. Cancelling a waiter does not cancel the durable
execution. Use `asyncio.timeout(...)` to bound a value-loading await.

## Value transport and limits

Inputs and outputs share automatic encoding. Scalars and supported lists/dictionaries retain
their structure; tuples become lists. Bulk data uses managed blob storage. The consuming worker
loads data leaves recursively, while `ArtifactRef` leaves remain references until explicitly
loaded. Return `ArtifactRef` values directly (or inside typed lists and dictionaries) so Athena
tracks lineage and cross-machine access automatically.

| Limit | Applies to |
| --- | --- |
| 1 MiB inline data | Cumulative across named inputs or outputs in one operation; larger reference-free JSON subtrees are uploaded automatically |
| 4 MiB complete message | Execution request or response, including reference metadata and its envelope; oversized metadata must be split into smaller operations |
| 10 MiB by default | A fully resolved value used by server-side control evaluation, such as a workflow condition |

Use `OutputHandle.from_data(value, format="json")` from `athena.output_handle` (also supports `"pickle"` and `"bytes"`) when you need explicit serialization.

---

Source: https://buildathena.dev/docs/sdk/decorators

# Decorators

Define workflows and blocks with signature-declared inputs. Blocks also declare outputs, Hydra config references, and execution environment metadata.

## @workflow

The workflow function signature declares the workflow's public inputs in parameter order. Athena uses those names, annotations, and defaults for discovery and the run input form. The decorator accepts optional `name` and `description`; declare inputs only in the function signature.

```python
from athena import workflow

@workflow(name="TrainModel")
def train_model(data_folder: str, epochs: int = 100):
    trained = train(data_folder=data_folder, epochs=epochs)
    return {"checkpoint": trained.output("checkpoint")}
```

The returned mapping declares the workflow's outputs. Blocks called inside the workflow declare their own inputs through their signatures and outputs through `@block(outputs=[...])`.

Use `.output(name)` to select outputs from both block and workflow calls, including
structural nodes such as `map_each`, `choose`, and `loop_until`. The same selector
works inside executing blocks and on independent Run handles.

## @block

The `@block` decorator transforms a function into an Athena block. Discovery records the block metadata, resolves its Hydra `ConfigRef`, and passes the exact composed mapping through `ctx.config`. Dataflow inputs come from the Python signature after `ctx`, and returned keys match the declared outputs.

athenalabs/blocks/train_vae.py

```python
from athena import BlockContext, BlockEnvironment, ConfigRef, ResourceSpec, block

@block(
    name="TrainVAE",
    description="Train a VAE on image data",
    outputs=["checkpoint", "samples"],
    config=ConfigRef(
        search_path="athenalabs/configs/train_vae",
        config_name="default",
    ),
    environment=BlockEnvironment(
        backends=["process", "docker", "kubernetes"],
        executable=["uv", "run", "python"],
        image="us-docker.pkg.dev/acme/athena/train-vae:sha",
        resources=ResourceSpec(
            cpu="2", memory="8Gi", gpu=1,
            gpu_memory="16Gi", accelerator_class="nvidia-l4",
        ),
    ),
)
async def train_vae(ctx: BlockContext, data):
    epochs = int(ctx.config.get("epochs", 100))

    for epoch in range(epochs):
        loss = train_epoch(model, data)
        await ctx.emit_metric("loss", loss, step=epoch)
        await ctx.emit_progress(epoch + 1, epochs)

    return {
        "checkpoint": model.state_dict(),
        "samples": samples,
    }
```

## Parameters

`def @block(name, description, outputs, config, environment, secrets)`

#### Parameters

| Name | Type | Description |
| --- | --- | --- |
| `name` | `str` | Block name. Defaults to the function name. |
| `description` | `str` | Block description. Defaults to the function docstring. |
| `outputs` | `list[str]` | Declared output names; the returned mapping must match exactly. |
| `config` | `ConfigRef \| None` | Hydra reference whose exact composed mapping becomes `ctx.config`. |
| `environment` | `BlockEnvironment` | Allowed backends, executable prefix, image, resources, and env. |
| `secrets` | `list[str]` | Required secret names resolved at execution time. |

## ConfigRef

A ConfigRef points at one Hydra config tree. Athena composes it during discovery and stores the exact mapping in the compiled execution plan. The config name is relative to the search path; directory components in the name retain Hydra package semantics.

```python
from athena import ConfigRef

ConfigRef(
    search_path="athenalabs/configs/train_vae",
    config_name="default",
    overrides=["optimizer=adam"],
)
```

## Environment

Environment metadata declares where and how a block can run. Omitting `backends` defaults to `["process"]` (an explicit empty list is rejected), `executable` defaults to `["python"]`, and omitted `ImageSpec` fields default to `Dockerfile`, `.`, `linux/amd64`, and `context_digest`. The scheduler matches ready nodes to an eligible backend on a live endpoint in the requested compute pool.

```python
environment=BlockEnvironment(
    backends=["process", "docker", "kubernetes"],
    executable=["uv", "run", "python"],
    image="us-docker.pkg.dev/acme/athena/train:sha",
    resources=ResourceSpec(
        cpu="4", memory="16Gi", gpu=1,
        gpu_memory="16Gi", accelerator_class="nvidia-l4",
    ),
)
```

Docker and Kubernetes enforce `resources`; Process ignores them. Container backends run code from `ATHENA_WORKSPACE=/athena/workspace`.

## Inputs

Inputs come from the function signature after `ctx`. Athena discovery records those parameter names and the workflow compiler wires them to upstream outputs.

```python
@block(outputs=["score"])
async def evaluate(ctx, data, checkpoint):
    score = run_eval(data, checkpoint)
    return {"score": score}
```

## Outputs

Outputs are declared on the decorator, and Athena validates that the returned mapping matches them exactly.

```python
@block(outputs=["model", "metrics"])
async def train(ctx):
    return {
        "model": model.state_dict(),
        "metrics": {"loss": 0.01, "acc": 0.99},
    }
```

---

Source: https://buildathena.dev/docs/sdk/control-flow

# Control Flow

Compose structural workflow nodes—parallel fan-out, conditional branching, and stateful loops—directly inside `@workflow` functions using `map_each`, `choose`, and `loop_until`.

Within a Run, `map_each` handles independent items, `choose` selects a branch, and `loop_until` carries state between iterations. A [separate Run](https://buildathena.dev/docs/sdk/evolutionary) can be useful when work needs its own lifecycle or launch policy.

Every structural node compiles into the workflow's durable DAG and exposes its named outputs via `.output(name)`.

## Parallel Fan-Out (`map_each`)

Expand a sub-graph once per item in a collection. Each item runs as an independent branch in the DAG and collects named outputs into aligned lists.

```python
from athena import map_each, workflow

@workflow(name="HyperparamSweep")
def sweep(dataset: str, learning_rates: list[float]):
    trials = map_each(
        collection=learning_rates,
        body=lambda lr: {
            "score": train_and_eval(dataset=dataset, lr=lr).output("score"),
        },
        max_items=32,
        name="sweep",
    )
    best = select_best(scores=trials.output("score"))
    return {"best": best.output("best")}
```

- `body` takes exactly one item parameter (no `*args`/`**kwargs`) and returns a mapping of named outputs.
- `max_items` optionally caps the collection size; omit it for no item limit. Concurrent dispatch is governed separately by your compute pool and team concurrency policy.

## Conditional Branching (`choose`)

Compile an `if / else` branch into the workflow DAG. Both `then` and `else_` compile in builder mode and return the same set of named outputs.

```python
from athena import choose, workflow

@workflow(name="TrainOrSkip")
def train_or_skip(dataset: str, baseline_score: float):
    candidate = train(dataset=dataset)
    decision = choose(
        condition=candidate.output("score") > baseline_score,
        then=lambda: {"deployed": deploy(checkpoint=candidate.output("checkpoint")).output("status")},
        else_=lambda: {"deployed": skip_deploy(reason="below_baseline").output("status")},
        name="deploy_gate",
    )
    return {"deployed": decision.output("deployed")}
```

- `then` and `else_` are zero-argument callables that must return the exact same output key names.
- Only the selected branch executes at runtime; downstream nodes consume `decision.output(...)` uniformly.

## Stateful Loops (`loop_until`)

Run an iterative sub-graph that threads named state bindings across iterations until `continue_if` evaluates to false.

```python
from athena import loop_until, workflow

@workflow(name="IterativeRefine")
def iterative_refine(initial_checkpoint: str, target_score: float = 0.95):
    result = loop_until(
        state={"checkpoint": initial_checkpoint, "score": 0.0, "step": 0},
        body=lambda checkpoint, score, step: (
            (next_run := refine_step(checkpoint=checkpoint, step=step)),
            {
                "checkpoint": next_run.output("checkpoint"),
                "score": next_run.output("score"),
                "step": step + 1,
            },
        )[1],
        continue_if=lambda checkpoint, score, step: score < target_score,
        max_iterations=10,
        name="refine_loop",
    )
    return {
        "checkpoint": result.output("checkpoint"),
        "score": result.output("score"),
    }
```

- `state` declares the initial named bindings (at least one). Any state key omitted from `body`'s return mapping carries forward unchanged.
- `continue_if` receives the same named state bindings and returns a boolean expression.
- `max_iterations` optionally bounds the loop; if `continue_if` still requests another iteration after `max_iterations`, the loop node fails cleanly.

## Failure Tolerance (`.with_options`)

Chain `.with_options(...)` on block/sub-workflow calls or `map_each` nodes during workflow construction to tolerate partial or optional failures without failing the entire Run:

```python
from athena import map_each, workflow

@workflow(name="FaultTolerantSweep")
def fault_tolerant_sweep(dataset: str, learning_rates: list[float]):
    # Allow individual trials to fail as long as at least 75% succeed
    trials = map_each(
        collection=learning_rates,
        body=lambda lr: {"score": train_and_eval(dataset=dataset, lr=lr).output("score")},
        name="sweep",
    ).with_options(min_success_ratio=0.75)

    # Optional diagnostic step: failure resolves its outputs to None instead of failing the Run
    report = generate_report(scores=trials.output("score")).with_options(allow_failure=True)

    return {"scores": trials.output("score"), "report": report.output("summary")}
```

- **Block or sub-workflow call:** `allow_failure=True` resolves a terminal failure's outputs to `None` so downstream nodes still run and the workflow can succeed.
- **`map_each` node:** `min_success_ratio` accepts a float in `[0.0, 1.0]` specifying the minimum fraction of items that must succeed. Setting `allow_failure=True` without `min_success_ratio` defaults `min_success_ratio` to `0.0`; `allow_failure=False` restores strict fail-fast semantics.

## Deferred Calls Inside Blocks

Inside an executing `@block`, you can also expand dynamic sub-graphs by returning an unawaited `child.output("x")` reference instead of awaiting the child call—Athena splices the deferred child call directly into the current Run's DAG.

## Human-in-the-Loop Pause and Resume

For runtime checkpoints that require human or Agent approval before continuing:
- Inside a `@block`, call `await ctx.pause(reason=..., input_schema=...)` (see [BlockContext](https://buildathena.dev/docs/sdk/block-context#pause)) to suspend the Run mid-execution and receive a typed resolution payload directly back when resumed.
- At the DAG level, attach a `pause` or `hold` gate with an optional `input_schema` (see [Gates](https://buildathena.dev/docs/features/gates)) to suspend execution reactively on status or metric events.

---

Source: https://buildathena.dev/docs/sdk/block-context

# BlockContext

The runtime context provided to blocks during execution.

Every block receives a BlockContext for inputs, config, secrets, events, artifacts, and platform communication.

```python
from athena import block, BlockContext

@block(name="MyBlock", outputs=["model"])
async def my_block(ctx: BlockContext, data) -> dict:
    # Inputs arrive as named function arguments
    batch = data

    # Emit metrics
    await ctx.emit_metric("accuracy", 0.95, step=10)

    # Register an explicit durable artifact
    checkpoint = await ctx.artifacts.register("model.pt", name="checkpoint")

    # Return plain values or choose artifact delivery explicitly
    return {"model": checkpoint.as_ref()}
```

## Block Arguments

Athena hydrates block inputs into the function signature after `ctx`. Plain durable data arrives as ordinary Python values, while explicit artifact pointers remain `ArtifactRef` values.

```python
from athena import ArtifactRef, BlockContext, block

@block(outputs=["report"])
async def evaluate(
    ctx: BlockContext,
    data,
    checkpoint_ref: ArtifactRef,
) -> dict:
    checkpoint_path = await ctx.artifacts.resolve(checkpoint_ref)
    return {"report": run_eval(data, checkpoint_path)}
```

## ctx.config

The exact configuration mapping composed from this block's Hydra `ConfigRef` and any matching Run Profile override. Dataflow inputs arrive through the block's function parameters after `ctx`, while composed Hydra config is accessed on `ctx.config`.

```python
# Access config values
learning_rate = ctx.config["learning_rate"]
batch_size = ctx.config.get("batch_size", 32)
```

## ctx.secrets & Credentials

Store lab secrets and storage connections (`gcs`, `s3`, or `shared_fs`) in the lab's **Credentials** tab. Athena encrypts credential values at rest and resolves only the secret names declared in `@block(secrets=[...])` into `ctx.secrets` (`dict[str, str]`) at execution time.

```python
@block(name="CallAPI", outputs=["response"], secrets=["OPENAI_API_KEY"])
async def call_api(ctx: BlockContext) -> dict:
    api_key = ctx.secrets["OPENAI_API_KEY"]
    response = await request(api_key=api_key)
    return {"response": response}
```

- Enter sensitive values directly in the **Credentials** UI so they stay out of agent tool history.
- Credential values are encrypted at rest with the server credential key; ordinary read APIs and the UI return metadata only.
- Each block receives only the secret names declared in its decorator.

> **Warning:** Never log or emit secret values. Treat `ctx.secrets` as plaintext and keep credential values out of logs, events, outputs, artifacts, and exception messages.

## emit_metric

`async def emit_metric(name: str, value: int | float, *, step: int | float = None) -> None`

Emit one scalar metric event. Metric names are case-sensitive and preserved exactly: use 1–255 ASCII letters, digits, `/`, `_`, `.`, or `-` (spaces, other characters, and nonfinite values raise `ValueError`). Use the same exact name in metric queries and gate predicates. Metrics stream to the UI in real time and can trigger [Gates](https://buildathena.dev/docs/features/gates).

#### Parameters

| Name | Type | Description |
| --- | --- | --- |
| `name`* | `str` | Metric name (e.g., "loss", "accuracy") |
| `value`* | `int \| float` | Finite scalar metric value |
| `step` | `int \| float` | Optional series coordinate |

```python
await ctx.emit_metric("vae/recon_loss", loss, step=epoch)
await ctx.emit_metric("validation/accuracy", 0.95, step=epoch)
```

## emit_metrics

`async def emit_metrics(metrics: Mapping[str, int | float], *, step: int | float = None) -> None`

Emit multiple scalar metrics with the same optional step.

```python
await ctx.emit_metrics(
    {"loss": loss, "accuracy": accuracy},
    step=epoch,
)
```

## emit_progress

`async def emit_progress(current: int, total: int, message: str = None) -> None`

Emit a progress event. Progress is displayed in the UI as a progress bar.

#### Parameters

| Name | Type | Description |
| --- | --- | --- |
| `current`* | `int` | Current progress value |
| `total`* | `int` | Total value for 100% completion |
| `message` | `str` | Optional status message |

## emit_log

`async def emit_log(message: str, *, level: Literal["debug", "info", "warning", "error"] = "info", source: str = None) -> None`

Emit a structured log event attached to the current run and block. Surrounding whitespace is trimmed and empty text is rejected.

```python
await ctx.emit_log("validation started", level="info", source="eval")
```

## Event delivery failures

Metric, progress, and log events are retried automatically and delivered best-effort by default so transient network issues do not abort a running block (validation errors still raise `ValueError`). Set `ATHENA_FAIL_ON_EVENT_ERROR=true` in the worker environment if a block must fail when an event cannot be delivered after retries—useful when a metric drives a gate.

## check_pause

`async def check_pause() -> bool`

Cooperative pause point. If the run is paused externally (for example, by a user or a gate), this call blocks until it is runnable again without requesting a pause itself. It returns `False` for compatibility, so callers should not branch on the result.

```python
for epoch in range(config.epochs):
    await ctx.check_pause()
    train_epoch()
```

## pause

`async def pause(reason: str | None = None, *, input_schema: Mapping[str, Any] | type[BaseModel] | None = None) -> Any`

Cooperatively pause the block's own Run and block until it is resumed, optionally requiring a typed human-in-the-loop (HITL) resolution payload.

- Pass a Pydantic `BaseModel` subclass as `input_schema` to send its JSON Schema on pause and receive a validated instance of that model back on resume.
- Pass a JSON Schema mapping (`dict`) to validate the resume payload on the server and receive the parsed `dict` back.
- Omit `input_schema` (`None`) to pause without requiring structured input (returns any payload supplied on resume, or `None`).

```python
from pydantic import BaseModel

class ReviewDecision(BaseModel):
    approved: bool
    notes: str = ""

decision = await ctx.pause(
    reason="Review validation metrics before deploying",
    input_schema=ReviewDecision,
)
if not decision.approved:
    return {"status": "rejected"}
```

## ctx.artifacts

`ctx.artifacts` exposes explicit artifact operations. Return plain values for ordinary outputs; Athena persists them as durable outputs and auto-publishes them. Use these helpers for named, UI-visible artifacts with explicit identity and lineage, or for external URIs.

### register

`async def artifacts.register(source: str | Path | bytes | Any, *, name: str = None, format: Literal['json', 'pickle', 'bytes'] = None, mime_type: str = None, tags: list[str] = None, metadata: dict = None, connection: str = None) -> RegisteredArtifact`

Register a plain local path or `Path` when Athena should manage the bytes, or an explicit URI plus `connection=` when the bytes should stay external. Registration creates the artifact; the block return decides how downstream sees it.

#### Parameters

| Name | Type | Description |
| --- | --- | --- |
| `source`* | `str \| Path \| bytes \| Any` | Plain local path/Path for managed bytes, URI for external refs, raw bytes, or in-memory value |
| `name` | `str` | Human-readable name |
| `format` | `Literal['json', 'pickle', 'bytes']` | Required for in-memory data; enables load() and as_data() for managed bytes |
| `mime_type` | `str` | MIME type for viewers and inspectors |
| `tags` | `list[str]` | Tags for filtering |
| `metadata` | `dict` | Additional metadata |
| `connection` | `str` | Named external connection required for URI-backed artifacts |

```python
checkpoint = await ctx.artifacts.register(
    "model.pt",
    name="vae_epoch_100",
    mime_type="application/octet-stream",
    tags=["vae", "baseline"],
    metadata={"epochs": 100},
)
metrics = await ctx.artifacts.register(
    {"loss": 0.02},
    name="metrics",
    format="json",
)
dataset = await ctx.artifacts.register(
    "s3://team-datasets/celeba/train.parquet",
    name="celeba-train",
    connection="team-bucket",
)
shared_report = await ctx.artifacts.register(
    "file:///mnt/team-reports/baselines/eval.json",
    name="baseline-shared-report",
    connection="team-nfs",
)
```

### return-time delivery

Registered artifacts are durable immediately. Use `as_ref()` when downstream should receive an `ArtifactRef`, or `as_data()` when downstream should receive the decoded value automatically. `as_data()` applies to managed artifacts with a loadable format; external artifacts use `as_ref()`.

```python
return {
    "checkpoint": checkpoint.as_ref(),
    "metrics": metrics.as_data(),
}
```

### load

`async def artifacts.load(ref: ArtifactRef | RegisteredArtifact) -> Any`

Load and deserialize a managed artifact using its stored `format`.

```python
metrics = await ctx.artifacts.load(metrics_ref)
```

### resolve

`async def artifacts.resolve(ref: ArtifactRef | RegisteredArtifact) -> Path`

Resolve a managed artifact to a local file path on the executing machine. External artifacts remain reference-only inside blocks and expose their location through `ref.uri`.

```python
weights_path = await ctx.artifacts.resolve(checkpoint_ref)
with open(weights_path, "rb") as f:
    model_bytes = f.read()
```

---

Source: https://buildathena.dev/docs/sdk/artifacts

# Artifacts

Durable artifact registration plus the helpers for choosing downstream delivery and reading artifacts back.

## ArtifactRef

`ArtifactRef` is the lightweight read-side pointer to a durable artifact. It carries the durable artifact ID, display name, and optional external URI.

```python
from athena import ArtifactRef

artifact = await ctx.artifacts.register(
    "checkpoint.pt",
    name="vae_weights",
    format="pickle",
    mime_type="application/octet-stream",
)

checkpoint_ref: ArtifactRef = artifact.as_ref()

print(checkpoint_ref.artifact_id)
print(checkpoint_ref.name)
print(checkpoint_ref.uri)  # None for managed artifacts
```

## Register Explicit Artifacts

`async def artifacts.register(source: str | Path | bytes | Any, *, name: str = None, format: Literal['json', 'pickle', 'bytes'] = None, mime_type: str = None, tags: list[str] = None, metadata: dict = None, connection: str = None) -> RegisteredArtifact`

Use a plain local path or `Path` when Athena should upload and manage the bytes. Use an explicit URI plus `connection=` when the bytes should stay external. For example, a managed checkpoint can follow training across machines. An external dataset stays in its original store, so each reader needs access to that location. In-memory registrations require an explicit `format`.

#### Parameters

| Name | Type | Description |
| --- | --- | --- |
| `source`* | `str \| Path \| bytes \| Any` | Plain local path/Path for managed bytes, URI for external refs, raw bytes, or in-memory value |
| `name` | `str` | Human-readable name |
| `format` | `Literal['json', 'pickle', 'bytes']` | Required for in-memory data; enables load() and as_data() for managed bytes |
| `mime_type` | `str` | MIME type for viewers and inspectors |
| `tags` | `list[str]` | Tags for filtering |
| `metadata` | `dict` | Additional metadata |
| `connection` | `str` | Named external connection required for URI-backed artifacts |

```python
report = await ctx.artifacts.register(
    "reports/eval.json",
    name="baseline-eval",
    mime_type="application/json",
    tags=["baseline", "val"],
    metadata={"split": "val", "fid": 12.3},
)

remote_dataset = await ctx.artifacts.register(
    "gs://datasets/celeba/train.parquet",
    name="celeba-train",
    connection="research-bucket",
)

shared_report = await ctx.artifacts.register(
    "file:///mnt/team-reports/baselines/eval.json",
    name="baseline-shared-report",
    connection="team-nfs",
)

metrics = await ctx.artifacts.register(
    {"loss": 0.02, "accuracy": 0.94},
    name="metrics",
    format="json",
)
```

## Choose Downstream Delivery

`register()` creates the durable artifact. Return `as_ref()` for an `ArtifactRef` or `as_data()` for a hydrated value (managed formats support both; external artifacts use `as_ref()`).

```python
@block(outputs=["checkpoint", "metrics"])
async def train(ctx: BlockContext) -> dict:
    checkpoint = await ctx.artifacts.register(
        "model.pt",
        name="vae_weights",
    )
    metrics = await ctx.artifacts.register(
        {"loss": 0.02},
        name="metrics",
        format="json",
    )

    return {
        "checkpoint": checkpoint.as_ref(),  # downstream gets ArtifactRef
        "metrics": metrics.as_data(),       # downstream gets {"loss": 0.02}
    }
```

### Artifact refs inside collections

You can return a list or dictionary containing `ArtifactRef` values as one block output. Athena stores supported containers as typed metadata, with bulk payloads in blob storage. Downstream hydration visits the container recursively: `as_ref()` leaves remain references and `as_data()` leaves become Python values.

```python
return {
    "images": [image_a.as_ref(), image_b.as_ref(), image_a.as_ref()],
    "details": {"metrics": metrics.as_data()},
}
```

Cache reuse and seeding create destination-run execution outputs while preserving every referenced artifact ID and its original producing attempt. Repeated references retain the same artifact identity. Immutable bytes are reused without downloading or decoding them during reuse.

Passing these structured outputs downstream establishes access to their referenced artifacts. A consuming block can use the received refs with `load()` or `resolve()`. Forwarding an output handle waits for the output to become available without hydrating its contents in the parent.

Athena tracks lineage and carry-forward reuse for `ArtifactRef` values returned directly or nested inside typed lists and dictionaries.

## Load and Resolve

`async def artifacts.resolve(ref: ArtifactRef | RegisteredArtifact) -> Path`

`async def artifacts.load(ref: ArtifactRef | RegisteredArtifact) -> Any`

Use `resolve()` when a downstream block needs a local file path. Managed artifacts resolve to local files. External artifacts—including `file://`, `s3://`, and `gs://` registrations—remain reference-only inside blocks; use `ref.uri` with code that can access the bound store or filesystem. Use `load()` for a managed artifact registered with a loadable `format`.

```python
checkpoint_path = await ctx.artifacts.resolve(checkpoint_ref)
weights = torch.load(checkpoint_path, map_location="cpu")

metrics = await ctx.artifacts.load(metrics_ref)
print(metrics["loss"])

print(dataset_ref.uri)  # External URIs stay pointer-oriented
```

## Return Values vs Artifacts

Return plain values for ordinary block-to-block data; Athena persists and auto-publishes them. Use explicit artifacts for named files, rich metadata, stable lineage, or external URIs.

```python
@block(outputs=["model", "metrics", "report_ref"])
async def train(ctx: BlockContext) -> dict:
    model_state = train_model(...)

    report = await ctx.artifacts.register(
        "reports/train-summary.json",
        name="train-summary",
    )

    return {
        "model": model_state,          # implicit durable data output
        "metrics": {"loss": 0.02},     # implicit durable data output
        "report_ref": report.as_ref(), # explicit durable artifact
    }
```

## Querying Artifacts (`client.artifacts`)

Both external callers (`AthenaClient.connect(...)`) and in-block callers (`ctx.athena`) can query artifact metadata and lineage through `client.artifacts` (`ArtifactsReadManager`):

```python
async with await AthenaClient.connect(lab_id="...") as client:
    recent = await client.artifacts.list(run_id=run_id, limit=20)
    matching = await client.artifacts.list(run_id=run_id, query="eval", limit=20)
    artifact = await client.artifacts.get(recent.artifacts[0].id)
    by_hash = await client.artifacts.by_hash(artifact.content_hash)
    lineage = await client.artifacts.lineage(artifact.id)
```

For artifact lineage, retention, and cross-machine reuse, see [Metrics, Artifacts & Inspectors](https://buildathena.dev/docs/features/inspectors#artifacts).

---

Source: https://buildathena.dev/docs/sdk/evolutionary

# Agents and Runs

Use the Python client to launch a workflow, direct an agent in a Session, and read a Run's outputs. Inside a block, the runtime supplies the client as `ctx.athena`. Scripts and notebooks can use `AthenaClient.connect()`.

## Launch a published workflow

Set `ATHENA_API_KEY` to a Lab API key for the study. In this example, `study_session_id` identifies an existing Session whose first attached repository contains the study workflow.

```python
from athena import AthenaClient

async with await AthenaClient.connect() as client:
    session = await client.sessions.get(study_session_id)
    study = session.repos[0].workflow("segmentation.py:segmentation_rd")
    run = await study.run(raw_s3="s3://mri/cohort-08/", cohort_name="cohort-08")
    report = await run.output("report")
```

`.run()` launches an independent Run from the attachment's published revision. Awaiting a named output waits for success and loads its value. Inside a block, calling a workflow directly adds a child to the current Run. [Block and workflow outputs](https://buildathena.dev/docs/sdk#waiting-and-forwarding-outputs)

## Ask an agent to change the next run

In the same client context, create an agent on the study Session using a model key available in your lab. `agent.send()` returns a receipt. Wait for the turn to complete before launching the published workflow again.

```python
from athena import AgentTurnStatus

agent = await session.agents.create(model_key=model_key)
receipt = await agent.send("Add a boundary-loss candidate. Commit and publish.")
if (await receipt.wait()).status == AgentTurnStatus.COMPLETED:
    rerun = await study.run(raw_s3="s3://mri/cohort-08/", cohort_name="cohort-08")
```

The new Run records the revision it used. The earlier Run retains its original revision. [Run provenance](https://buildathena.dev/docs/features/provenance)

## Evolutionary search

A research workflow can repeat the selection step across generations. Agents edit candidate branches, an evaluator scores the published revisions, and your code chooses which branches seed the next round. Hill climbing keeps one incumbent. A population search can retain or combine several parents. Set a generation budget and archive finished Sessions before retiring their branches. [Evolutionary workflows](https://buildathena.dev/docs/features/evolutionary)

## Reinforcement learning

A rollout can also produce training data for an external trainer. Register a lab inference connection for the sampler, create the agent with its `model_route_id`, and route its calls through a trajectory-specific capture URL. The rollout emits a reward with `await ctx.emit_metric("reward", score)`. After the Run succeeds, the trainer reads `await run.metric("reward")` and pairs it with the captured trajectory to update the model. [Python API reference](https://buildathena.dev/docs/sdk/api)

Prime RL can launch a Run per task through a Verifiers harness. With Tinker, the training script gives each rollout its own capture URL and joins recorded tokens and log probabilities to the Run's reward. [Verifiers harness setup](https://github.com/PrimeIntellect-ai/verifiers/blob/ed70053b6a7a4079d6976e03bdcd7d420356d594/docs/harnesses.md) · [Tinker capture proxy setup](https://github.com/thinking-machines-lab/tinker-cookbook/blob/8bf7dd6192a3f1fa64640a04ec54a7f6866bbd83/tinker_cookbook/capture/proxy/README.md)

---

Source: https://buildathena.dev/docs/features

# Features

Core capabilities that make Athena workflows reproducible, observable, and controllable.

- [**Event-Driven Coding Agents**](https://buildathena.dev/docs/features/agent) — Sync repositories, build pipelines, run them, and recover cleanly from failures.
- [**Metrics, Artifacts & Inspectors**](https://buildathena.dev/docs/features/inspectors) — Durable artifacts with lineage and live browser views for metrics, events, and outputs.
- [**Config**](https://buildathena.dev/docs/features/config) — Hydra block configuration and Run Profile overrides for reproducible experiments and sweeps.
- [**Memory**](https://buildathena.dev/docs/features/memory) — Persistent lab notes, revision history, and reference graphs linking findings to runs and artifacts.
- [**Gates**](https://buildathena.dev/docs/features/gates) — Event-driven control-plane policies to hold, pause, kill, start runs, or wake agents on live metrics.
- [**Compute**](https://buildathena.dev/docs/features/compute) — Attach process, Docker, and Kubernetes endpoints and schedule one workflow across compute pools.
- [**Provenance**](https://buildathena.dev/docs/features/provenance) — Commit-pinned runs, deterministic caching, and run seeding with full lineage.
- [**Sessions & MCP**](https://buildathena.dev/docs/features/mcp) — Collaborate in shared sessions with private branch bindings and connect external coding agents over MCP.
- [**Research Workflows**](https://buildathena.dev/docs/features/research-workflows) — Build a meta-workflow that gives Agents tasks during a Run and evaluates their work.
- [**Evolutionary Workflows**](https://buildathena.dev/docs/features/evolutionary) — Branch, evaluate, and select candidate implementations with durable lineage.

---

Source: https://buildathena.dev/docs/features/agent

# Event-Driven Coding Agents

Athena's built-in session turns research directives into runnable workflows, tracks live run state, and verifies execution constraints before launching.

Sessions are shared within a lab; each member owns private Agents, runtime state, and an ordered attachment list.

## How Sync Connects Your Repository

Running `athena sync` enrolls each checked-out Git repository in a lab and makes its checked-out branch available as a live authoring context—the files, Git state, blocks, workflows, config, and inspectors a Session can inspect and edit.

- Each member selects one branch context through each of their attachments.
- Keep `athena sync` running while you author; use `--limit 0` when the machine should provide authoring without local Process execution.
- When ready to run elsewhere, commit and publish—Athena pins execution to that exact published commit while your synced checkout stays live for the next edit. See [Provenance](https://buildathena.dev/docs/features/provenance).

## What It Sees

Each Agent works from its owner's ordered attachment selections, the selected workflow, live run state, and any node, run, artifact, gate, or inspector context attached from the UI.

| Attachment | Why it matters |
| --- | --- |
| **Node** | Targets an edit, retry, or review step at one point in the DAG. |
| **Run** | Carries status, failure context, commit pinning, and live output history. |
| **Artifact** | Narrows the task to one output, lineage chain, or inspector view. |
| **Gate / Inspector** | Lets the session change overlays without changing the structural workflow. |

## Governance and Scoping

Each Agent carries explicit, server-enforced controls:

- **Execution authority (`authority`):** Defaults to `Owner` (live-resolved from the owning user's Lab Role for humans) or a pinned built-in (`admin`, `editor`, `viewer`) or custom Lab Role (default for scoped API credentials and narrowed-launcher blocks; updated via `SetAgentRole`). Role assignment enforces strict subset attenuation—a caller can never grant actions outside its own effective role.
- **Approval mode (`approval_mode`):** `ask` (reads auto-allow; mutations and destructive calls confirm), `edits` (default; reads and mutations auto-allow; destructive calls confirm), or `skip` (all trusted valid calls auto-allow).
- **Memory namespaces (`memory_namespaces`):** An absent restriction allows all namespaces within the Agent's authority. An empty list disables memory. A non-empty list restricts reads and writes to those namespaces (updated via `SetAgentMemoryNamespaces`).
- **Role discovery vs. management:** In-session Agents cannot manage Lab Roles; they can inspect assignable roles via read-only `athena_assignable_roles` bounded by the intersection of the owner's live role and the Agent's pinned authority.
- **Controller Agent visibility:** Ordinary Agents remain owner-private; controller-created Agents additionally permit read-only lab observation by Run viewers and lab-scoped block-controller management.

> **Tip:** Shift+click the most specific node, artifact, gate, or inspector you can to attach it as context—targeted attachments produce smaller, safer edits than a broad “fix the workflow” directive.

---

Source: https://buildathena.dev/docs/features/inspectors

# Metrics, Artifacts & Inspectors

Durable artifacts with lineage and browser-based views that sit on top of a run to visualize metrics, artifacts, and live state without changing the structural workflow.

## Artifacts

Durable, named outputs with stable identity, lineage, and cross-machine access. Use ordinary return values for lightweight wiring and artifacts for datasets, checkpoints, plots, and reports you want to inspect, compare, or reuse.

### Managed vs External

Both carry identity, MIME/format metadata, annotations, and lineage—only where bytes live (Athena-managed storage or external URI) differs:

- **Managed artifact:** Bytes live in Athena-managed storage and are materialized automatically onto any executing machine.
- **External artifact:** Athena records the external URI and metadata without copying bytes. Deleting the artifact removes Athena's record and lineage, never the external object.

### Lineage

- Lineage follows the producing attempt's resolved inputs.
- Cache reuse and seeding link destination outputs back to the **original artifact and producer** (including nested references inside typed lists/dicts) without copying rows.
- In the artifact explorer, gold = produced here, purple = cached, blue = seeded. **View source** jumps to the producing run (or shows **Source deleted** if that run was deleted).

### Retention & Deletion

- Deleting a terminal Run removes its execution history while **retaining any artifact still referenced** by another Run's inputs or outputs.
- Managed bytes are garbage-collected only after the last referencing consumer is deleted.

### Search & Inspection

Inspectors and agents query artifacts through the same logical interface (`POST /api/artifacts/search` or `athena_artifact(action="search", ...)`), sorting by `created_at`, `size_bytes`, or `name` (`asc` / `desc`):

```json
{"action":"search","sort_by":"size_bytes","sort_order":"desc","limit":10}
```

> **Directive:** Compare the new evaluation report artifact against the baseline run.

## What Inspectors Act On

Inspectors get data from the runs that are selected. They visualize live run state, compare multiple runs, and query metric history and run events across the selected set.

- **Artifacts:** Supports Athena-managed artifacts and external GCS or S3 objects (via signed read URLs from the active connection). Shared-filesystem `file://` artifacts appear as metadata and URI references.
- **Scoped access:** Covers artifacts produced by selected runs, consumed through their persisted resolved inputs, or referenced by their live outputs (`getArtifactMeta` and `fetchArtifact` enforce the same selected-run scope).

You can ask the agent to build inspectors directly from the selected runs and artifacts:

> **Directive:** Build an inspector that compares loss, accuracy, and learning-rate curves across the selected runs, with one legend and synchronized hover.

> **Directive:** Build an inspector that lays out the selected artifacts side by side, groups them by sample or node, and surfaces the biggest regressions first.

## Examples

## Debug With Directives

Inspectors are normal agent-editable UI. Attach an existing inspector and describe what needs to change:

> **Directive:** I can't see that image. Make the preview fit cleanly, add zoom, and show the original resolution.

> **Directive:** This chart is hard to read. Label the axes, separate baseline vs current run, and make the hover state show exact values.

## Live Runtime Flow

- Bundles load from a **dedicated isolated inspector origin** (no app cookies, storage, DOM, or direct APIs), communicating only over the authorized bridge.
- Agents author, build, and diagnose inspectors via `athena_inspector`; attach and view them from the run overlay's **Add Inspector** UI.

## Build & State

An inspector is a static HTML/JS bundle under `discovery.inspectors_paths` in `athena.yaml`:

```text
athenalabs/inspectors/my-inspector/
├── manifest.json
├── src/
│   ├── index.html
│   └── inspector.js
└── dist/
    └── index.html
```

- The connected daemon watches `src/`, rebuilds into `dist/index.html`, uploads changed bundles to managed storage (so the last successful build stays viewable offline), and live-reloads open overlays without restarting runs.
- A failed rebuild surfaces its error while preserving the last successful version (**Dismiss** returns to that working view).
- Viewer state persists in browser localStorage (JSON-serializable, up to 512 KiB).

---

Source: https://buildathena.dev/docs/features/config

# Config

Athena uses Hydra for block configuration. Discovery resolves each block's `ConfigRef` into the exact composed mapping before a run is compiled.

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

## Run Profiles

Reusable, lab-owned launch configuration, execution placement, and gate policy—kept separate from your workflow code.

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

---

Source: https://buildathena.dev/docs/features/memory

# Memory

Persistent lab notes, revision history, and reference graphs linking experimental findings directly to runs and artifacts.

## Shared Lab Notes

Lab notes live at the lab level so humans and agents share one durable research log across sessions and runs. Use notes to record substantive findings, design decisions, failure analyses, and open questions—skip routine bookkeeping or raw tool logs.

- Agents read, write, and query notes through `athena_note` (`list`, `get`, `save`, `delete`, `history`, `namespaces`) and the HTTP API under `/api/v1/labs/{lab_id}/notes/*`.
- Every save records a new revision, so you can inspect prior versions through note history without losing earlier conclusions.

## Memory Namespaces

Each Note belongs to one namespace (1–100 characters). Note links stay within that namespace, including `default`.

- Use `athena_note(action="namespaces")` to discover accessible namespaces. Filter list and graph requests with `namespaces`, an array of exact names. An omitted or empty filter searches all accessible namespaces.
- Save with `namespace`. Omission preserves the namespace on edit. New Notes default to `default` for humans and unrestricted Agents, or the sole granted namespace for a scoped Agent. Agents with several grants must choose one. Null and blank names are invalid.
- Grant Agents access through `memory_namespaces`. Children inherit omitted grants within the parent's authority. An empty grant disables memory.

A shared namespace lets reviewers build on the same findings. Separate namespaces can keep independent experiments from influencing each other. An Agent comparing both experiments can be scoped to both namespaces.

## Reference Graph

Notes link directly to the runs, artifacts, and other notes they cite. Querying the note graph in the UI or via `POST /api/v1/labs/{lab_id}/notes/graph` lets humans trace why a decision was made and jump straight back to the producing run or artifact (agents navigate links via `athena_note` `list`/`get`).

> **Directive:** Summarize what changed between the baseline and candidate runs in a lab note, linking the evaluation artifacts and noting the remaining failure cases.

## Controlling Agent Memory Access

Each user can toggle whether their agents are allowed to read and write lab memory for a lab via the Notes panel toggle or `PUT /api/v1/labs/{lab_id}/notes/memory-access` (per user, per lab; requires `ManageNotes`):

```json
{"memory_access_disabled": true}
```

Disabling agent memory access keeps existing notes intact for human review while preventing agents from reading or mutating lab notes.

---

Source: https://buildathena.dev/docs/features/gates

# Gates

Durable control-plane policies that watch typed run events and automatically hold, pause, resume, kill, start runs, wake a private Agent, or dispatch an external webhook.

Gates run in the control plane independently of block code. Define launch gates in a [Run Profile](https://buildathena.dev/docs/features/config#run-profiles) or add runtime gates through an Agent or the API. The Run overlay shows firing history and lets you change budgets.

## Gate Definition

Every gate pairs **one typed predicate**, **ordered actions**, and a **firing budget** (plus an optional **`input_schema`** on `pause` or `hold` gates):

```yaml
name: review_failed_training
description: Hold deployment and inspect the failure
predicate:
  attemptStatus:
    status: ATTEMPT_STATUS_FAILED
    node: train_vae
actions:
- hold:
    node: deploy
- wake:
    context: Inspect the failed training attempt before continuing.
    agentMode: WAKE_AGENT_MODE_NEW_ONCE
budget:
  unlimited: {}
```

### Targets

Predicates and node actions target either `node: <regex>` (matching the full runtime node ID, such as `train_vae` or `'sweep\[3\]/train_vae'`, rather than display labels like `TrainVAE`) or `block: {repoUrl, blockKey}` (matching every call to that block across revisions).

## Typed Predicates

| Predicate | Matches |
| --- | --- |
| `run_status` | Run lifecycle (`created`, `running`, `paused`, `killing`, `succeeded`, `failed`, `killed`, `any`). |
| `attempt_status` | Attempt lifecycle (`pending`, `dispatched`, `running`, `succeeded`, `failed`, `killed`, `any`, etc.) on a `node` or `block`. |
| `metric_threshold` | A single emitted metric sample (`>`, `<`, `>=`, `<=`, `==`, `!=`). |
| `metric_window` | Reduction (`min`, `max`, `mean`, `slope`, `std`) over 2–1,000 samples for one attempt. |
| `compound` / `not` | Combine predicates (`and` / `or` / `not`) evaluated against the **same** event. |
| `gate_ref` | Runtime gates only — reuses another active gate's predicate result on the same event (acyclic). |

```yaml
name: plateau_loss
predicate:
  metricWindow:
    metricName: vae/recon_loss
    window: 3
    reducer: METRIC_REDUCER_SLOPE
    operator: METRIC_COMPARISON_OPERATOR_GREATER_THAN
    threshold: -1.0e-05
    node: train_vae
actions:
- pause: {}
budget:
  remaining: '1'
```

## Ordered Actions

A `hold` lets independent branches continue during review. A `pause` applies to the whole Run. A `wake` asks an Agent to follow up and a `webhook` notifies an external service. Neither waits for approval on its own.

A gate can run up to **one control action** (`start`, `resume`, `pause`, `hold`, `kill`), up to **one `wake`**, and any number of **`webhook`** actions (control always runs first; `wake` and `webhook` follow in declaration order):

- **`hold`** — pauses matching nodes while earlier nodes and independent branches keep running:

- **`pause` / `resume` / `start` / `kill`** — acts on the gate's own Run by default, or on 1–100 target Runs in the same lab via `runs: {runIds: [...]}`.
- **`wake`** — enqueues private Agent work with `context` (a notification, not a barrier; pair with `hold` or leave downstream Runs in `created` when human/Agent approval must precede execution).
- **`webhook`** — asynchronously POSTs a canonical JSON envelope (`event: "gate.fired"`, `lab_id`, `run_id`, `gate_id`, `gate_name`, `gate_firing_id`, `trigger_event`, `input_schema`) to an external HTTPS URL. A supplied signing reference must be nonblank. Delivery validates public IPs (blocking localhost, private ranges, and cloud metadata endpoints), disables proxies and redirects, enforces a 10-second timeout, sends `X-Athena-Delivery: <gate_firing_id>:<action_index>`, and optionally signs `<timestamp>.<body>` with HMAC-SHA256 (`X-Athena-Signature: t=<unix_ts>,v1=<hex>`) using the lab secret named by `secret_ref`. In the Python SDK, construct with `WebhookGateAction(url, secret_ref=...)`.

## Typed HITL Resolution (`input_schema`)

Gates with a `pause` or `hold` action may attach an optional `input_schema` (`input_schema_json` on wire; accepts a JSON Schema mapping or Pydantic `BaseModel` subclass in the Python SDK `GateDefinition`). Resuming the paused Run (`ResumeRun` / `run.resume(expected_review_id=snapshot.pause_review_id, input=...)`) or releasing held nodes (`ReleaseHeldNodes` / `run.release_held_nodes(nodes, expected_review_ids={n: snapshot.held_review_ids[n] for n in nodes}, input=...)`) requires a payload matching that schema and records a `GateEvent.resolved` journal event.

Omit `input_schema` when resuming or releasing held nodes is enough to signal approval. For structured reviews, prefer a small, flat Pydantic model in Python. Describe each field, use enums for fixed choices, and set meaningful bounds on numbers. Require only the fields needed to resolve the review.

A gate validates and records the response. If the workflow needs to branch on a choice such as `approve` or `revise`, use `await ctx.pause(...)` inside a block and branch on the returned decision.

### Cross-Run Chaining

To start Runs B and C automatically after Run A succeeds:
1. Create B and C in `created` state (`athena_run_plan(action="create", ...)`).
2. Attach a `runStatus: {status: RUN_STATUS_SUCCEEDED}` gate on A with `start: {runs: {runIds: [B, C]}}` before starting A (runtime gates only see future events).
3. Start A — Athena starts B and C durably when A finishes, even if A becomes terminal.

## Wake Routing

An exact wake continues an existing conversation. A reused Agent can build context across firings, while a fresh Agent starts each review independently.

Every `wake` action needs `context` and targets an Agent in one of three ways:

| Target | Field | Behavior |
| --- | --- | --- |
| **Exact Agent** | `agent_id` | Targets one active private Agent owned by the run principal (**Copy Agent ID** on any Agent tab). Validated at admission; if it disappears later, skipped with `transcript_unavailable`. |
| **Lazy (reused)** | `agent_mode: new_once` | Creates one private Agent on the first deliverable firing and reuses it (not replaced if later deleted). |
| **Lazy (fresh)** | `agent_mode: new_each` | Creates a fresh private Agent per distinct firing (replays stay idempotent). |

- **Permissions, authority, memory & model (lazy modes):** Set `approval_mode` (`ask`, `edits` default, or `skip`), optional `authority` (role ceiling; omitted inherits the Run's authority ceiling), optional `memory_namespaces` (lab memory namespace restriction; omitted grants all lab memory, an empty grant disables memory), and optional `model_selector` (omitted = platform default). None of these creation options are allowed on exact `agent_id` targets. On session-backed runs, a missing model rejects admission and is not cached.
- **Sessionless runs:** Control actions and finite budgets still apply, but wake is skipped with `launch_session_unavailable` and creates no private agent state.

## Budget

Budget is a reversible firing limit:

- Omitted on create: **1** firing (`{remaining: "1"}`).
- `{unlimited: {}}`: unlimited.
- `{remaining: "0"}`: exhausted / Off (in the UI, On sets `1`, Off sets `0`). Re-arming ignores prior backlog.

## Immutable Definitions and Retirement

A gate's predicate and actions are immutable. Use budget `0` to pause a gate temporarily, or **retire** it permanently (preserving its definition and firing trace) and create a replacement.

> **Directive:** Create a one-firing gate that pauses when Preprocess succeeds.

> **Directive:** Wake a fresh Agent whenever `val/loss` exceeds 2.0.

> **Tip:** Metric predicates evaluate metrics emitted by your blocks via `await ctx.emit_metric(...)`.

---

Source: https://buildathena.dev/docs/features/compute

# Compute

Run blocks across process, Docker, and Kubernetes backends. Athena routes work through durable compute pools and live endpoints, matching each node's resource requirements to available capacity.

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

## Docker Runner Requirements

Athena discovers Docker capacity automatically from the Docker CLI environment: CPU/RAM via `docker info` and NVIDIA GPU UUIDs, classes, and VRAM via `nvidia-smi`.

- Install the Docker CLI on `PATH` connected to a running local engine (`unix://` socket or loopback `tcp://` with explicit port; use `DOCKER_HOST`, `DOCKER_CONTEXT`, and `DOCKER_CONFIG`).
- For GPU work, install NVIDIA drivers and the **NVIDIA Container Toolkit**.
- `shared_memory` configures `/dev/shm` via `--shm-size`.
- Use pullable images with dependencies outside `/athena/workspace`, and expose Athena through a public HTTPS endpoint reachable from the containers.

## Kubernetes runner configuration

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

Select pools and backends in a [Run Profile](https://buildathena.dev/docs/features/config#run-profiles):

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

---

Source: https://buildathena.dev/docs/features/provenance

# Provenance

Athena pins every run to exact resolved commits, computes deterministic machine-agnostic cache keys, and lets you seed outputs from prior runs with full lineage.

## Commit-Pinned Runs & Published Revisions

- Runs compile against **exact resolved commits** for full reproducibility. When you have local edits, choose **Publish and Run** (or publish first) to snapshot and pin them.
- Publishing registers a revision and its discovery snapshot lab-wide so other authorized Sessions, Agents, and MCP clients can reference it. Unpublished edits and attachment selections remain private.
- Bundle upload is off by default. Select **Upload a code bundle for this commit** in the Run dialog or set `upload_code_bundle=true` on the publication tool to upload or reuse the root commit's bundle. You can supply a published revision later with `athena_code_bundle`. A container attempt that needs that bundle waits for it at placement.
- Creating an Athena branch selects an existing published commit without touching origin until the first Publish (later publishes fast-forward with an exact Git lease).

## Shared Branch Contexts

Each repository + branch pair has one canonical authoring context. Every lab member owns an ordered set of user-owned Session attachments—when two members select the same branch, they collaborate on the same logical context.

Cross-repository workflows pin every referenced repository explicitly.

## Safe Endpoint Placement

- **Clean & published:** Athena can materialize the exact published commit on any connected endpoint automatically.
- **Dirty or unpublished:** Work stays host-affine on its authoring checkout and is never copied across endpoints.
- **Worktree adoption:** Each `athena sync` exclusively owns its local Git clones. If a new sync replaces an endpoint identity for the same clone, Session preparation atomically adopts existing managed worktrees with local edits and unpublished commits intact.
- **Coordination:** Use **Switch branch** to change an attachment's branch, commit and publish before needing portable placement, and inspect any placement error before retrying with `portable` or `published_head`.

## Caching & Seeding

### Resolution Policy

A [Run Profile](https://buildathena.dev/docs/features/config#run-profiles) can set `resolution` per node. The default cache policy reuses matching work and runs the node on a miss. Execute mode is useful for a fresh measurement. Seeding selects specific prior outputs, for example to keep the training dataset fixed across experiments.

```yaml
execution:
  defaults:
    resolution:
      mode: RESOLUTION_MODE_CACHE
  overrides:
    - node: train_vae
      resolution:
        mode: RESOLUTION_MODE_EXECUTE
```

Changed nodes, cache misses, and downstream dependencies of changed work still re-execute.

### What Invalidates the Cache

A node's cache key is machine-agnostic and covers five inputs—changing any one produces a new key:

- **code** — Repository identity and exact commit SHA
- **config** — Any config value change for the node
- **node** — Exact node identity in the compiled plan
- **inputs** — Exact runtime values and artifact or data identities
- **upstream** — Any upstream node's cache key changed (transitive invalidation)

### Seeding from Prior Runs

Use the exact node IDs from your workflow and the source Run UUID. For example, you could ask the Agent to reuse the download and preprocessing outputs while changing training parameters.

> **Directive:** Rerun from run #42 but change the scheduler to cosine annealing and increase epochs to 200.

```yaml
execution:
  overrides:
    - node: download_data
      resolution:
        mode: RESOLUTION_MODE_SEED
        sourceRunId: 8d73b8d7-3f61-4f68-a846-c2c277f27af1
    - node: preprocess
      resolution:
        mode: RESOLUTION_MODE_SEED
        sourceRunId: 8d73b8d7-3f61-4f68-a846-c2c277f27af1
```

### Which Artifacts Reuse Carries Forward

| Source output | New run after cache reuse or seeding |
| --- | --- |
| Direct `artifact.as_ref()` / `artifact.as_data()` | New output referencing the original artifact and producer |
| Typed list or dict with artifact refs | Preserves artifact references at every nesting level |
| Opaque payload with hidden refs | Reused unchanged; hidden refs are not rewritten |
| Registered artifact not linked to an output | Not carried forward |

> **Tip:** Keep data download blocks separate so they cache independently. Use config overrides instead of code edits for hyperparameter sweeps. That avoids code churn, but changed config values still produce new cache keys.

---

Source: https://buildathena.dev/docs/features/research-workflows

# Research Workflows

In Athena, a **meta-workflow** is a workflow that gives an Agent work to do during a Run. A block creates or selects an Agent in a Session, sends it a task, and uses the result to decide what happens next. The workflow sets the rules for evaluating the Agent's work.

For example, launching three packing algorithms in parallel and comparing their scores is Run orchestration. To turn that experiment into a meta-workflow, have an Agent revise the packing algorithm, evaluate its revision, and send the score back to the Agent for another attempt. An Agent that only launches the experiment from chat is outside that loop.

## An MRI study

A new cohort of brain MRI scans arrives. The lab needs a segmentation model that works on patients the model has never seen. One Athena workflow can run that study for every cohort, with agents writing the workflows that depend on the incoming data.

## Change the research plan in code

In the video, one agent prepares the data and ten agents each test one training idea. You set the team size and the number of trials per idea in Python.

- **Run five data-engineering agents in parallel.** In `prepare_dataset`, start one agent per site. Each writes an importer for its site's scans on a separate branch. Wait for all five imports, combine the datasets, and check that each patient appears in only one split.
- **Give the strongest ideas two more rounds.** In `develop_model`, keep the three branches with the lowest validation error. Each round, give the agents their last validation results, run their revised training workflows, and score the new models on the same validation set. Combine the best revision from each branch. The combined model still needs less than 2% validation error to reach blind review.

For established ways to choose what to try next, including hill climbing and OpenEvolve, see [Evolutionary Workflows](https://buildathena.dev/docs/features/evolutionary).

---

Source: https://buildathena.dev/docs/features/evolutionary

# Evolutionary Workflows

Explore candidate branches in parallel, evaluate exact published revisions, and preserve reproducible lineage across generations.

## Choose a search strategy

In hill climbing, each trial starts from the best branch so far. Keep the new revision if its score improves, then start the next trial from the winner.

OpenEvolve maintains several populations of candidate programs. Agents propose edits, an evaluator scores them, and promising programs periodically move between populations so other branches can build on them. [OpenEvolve implementation](https://github.com/algorithmicsuperintelligence/openevolve)

## Ownership & Lifecycle

Athena supplies durable resources and replay identity. Population scheduling, selection, merge, promotion, and cleanup remain controller logic.

- **Bounds & records:** Keep population size, generations, concurrency, and waits bounded. Record failed or blocked candidates alongside scores before selecting the next parent (`seed → branch candidates → edit + publish → evaluate → select survivors`).
- **Controller recovery:** Controllers can manage Runs and controller-created Agents across the lab, so a replacement controller can resume saved IDs; ordinary human Agent chats and attachment selections remain user-private.
- **Batch cleanup:** At completed batch boundaries, archive finished candidate Sessions (`await session.archive()`) and retire abandoned branches (`await repo.retire_branch(name=...)`) so managed worktrees don't accumulate on daemons. Keep the seed, winners, promoted branches, and active work.

Run proxy-based reinforcement-learning rollouts, pairing captured Agent trajectories with Athena rewards for training in your own framework.

[Use Agents and Runs from Python →](https://buildathena.dev/docs/sdk/evolutionary)

---
