<!-- Verified against codebase: 2026-12-11 -->

# buildathena-sdk

[![PyPI version](https://img.shields.io/pypi/v/buildathena-sdk)](https://pypi.org/project/buildathena-sdk/)
[![Python 3.11+](https://img.shields.io/badge/python-3.11%2B-blue)](https://www.python.org/downloads/)
[![Status: Alpha](https://img.shields.io/badge/status-alpha-orange)](https://buildathena.dev)

Python SDK for building blocks and workflows on the [Athena Labs](https://buildathena.dev) ML orchestration platform. Athena Labs makes ML workflows reproducible, observable, interruptible, and composable through a DAG execution engine with a built-in session that can build, run, monitor, and repair pipelines.

> **Alpha software** — APIs may change between releases. Pin your version in production.

## Installation

```bash
ATHENA_VERSION="$(athena --version | awk '{print $2}')"
pip install "buildathena-sdk==${ATHENA_VERSION}"
```

Requires Python 3.11+.

## Quick Start

Define a block, read resolved config from `ctx.config`, emit metrics and progress, and register an explicit artifact when you want a durable named asset:

```python
from athena import BlockContext, ConfigRef, block

@block(
    name="TrainModel",
    outputs=["checkpoint"],
    config=ConfigRef(search_path="conf", config_name="train"),
)
async def train_model(ctx: BlockContext) -> dict:
    epochs = int(ctx.config.get("epochs", 100))
    learning_rate = float(ctx.config.get("learning_rate", 1e-3))

    for epoch in range(epochs):
        loss = train_epoch(lr=learning_rate)
        await ctx.emit_metric("loss", loss, step=epoch)
        await ctx.emit_progress(epoch + 1, epochs)
        await ctx.check_pause()  # cooperative pause point

    checkpoint = await ctx.artifacts.register(
        "model.pt",
        name="checkpoint",
        format="pickle",
        mime_type="application/octet-stream",
        tags=["training", "final"],
    )
    return {"checkpoint": checkpoint.as_ref()}
```

Portable resource requests may include CPU, system memory, `/dev/shm` shared
memory, ephemeral local storage, and accelerator requirements. `memory` is the
total container RAM reservation/limit. `shared_memory` is only the `/dev/shm`
mount-size ceiling: it may be used without `memory` or be larger than `memory`,
and it does not create an additional physical RAM pool. When `memory` is
omitted, RAM remains unreserved.

```python
from athena import BlockEnvironment, ResourceSpec

environment = BlockEnvironment(
    backends=["docker", "kubernetes"],
    image="us-docker.pkg.dev/acme/athena/train:2026-08-24",
    resources=ResourceSpec(
        cpu="2",
        memory="4Gi",
        shared_memory="8Gi",
        ephemeral_storage="16Gi",
    ),
)
```

`ConfigRef`, `ResourceSpec`, `ImageSpec`, and `BlockEnvironment` construct canonical
Protobuf declarations that preserve authored intent. Rust selects `process` when
`backends` is omitted and rejects an explicitly empty selection. Rust supplies
omitted image defaults: `Dockerfile`, `.`, `linux/amd64`, and `context_digest`.
Python supplies only its interpreter convention (`["python"]`). `@block` captures its own copy, and
discovery adds the block identity without changing the authored declaration.
Rust discovery admission validates resource quantities and combinations; invalid
domain values are reported during admission. Python still rejects invalid
function signatures and arguments that cannot be encoded in the declared types.

The Rust endpoint resolves scanner exclusions from `athena.yaml` and passes them
to Python. Standalone `athena-discover blocks`, `WorkspaceScanner`, and
`scan_workspace` use a generated projection of the same Rust-owned defaults.
Use `--exclude-paths` with a JSON array or the Python `exclude_paths` argument
to override them; an empty list disables configurable exclusions.

Docker supports `shared_memory` and intentionally does not match requests that
contain `ephemeral_storage`. Kubernetes supports both.
Process accepts resource-bearing work but does not enforce or reserve those
fields. Omit `process` from `BlockEnvironment.backends` when enforcement is
required.

Docker and Kubernetes mount the exact run code bundle at `/athena/workspace`,
set `ATHENA_WORKSPACE=/athena/workspace`, and execute with that directory as the
working directory. The Dockerfile owns dependency installation and environment
layout; the runtime mount hides anything the image placed under the reserved path.
Ensure the declared executable resolves through `PATH` or use an absolute path.
`BlockEnvironment.executable` overrides the image's `ENTRYPOINT` and `CMD` on both
backends, and Athena appends `-m athena.harness`. Include any required runtime
wrapper explicitly in that prefix.
Process workers set `ATHENA_WORKSPACE` to a fresh detached, attempt-owned worktree
at the exact `code_ref` commit. An ignored authoring `.venv` is not copied there;
reuse requires a prepared interpreter available on the execution endpoint.

## Consuming Inputs

Block inputs come from the Python signature after `ctx`. Athena hydrates those
arguments from upstream outputs before invoking the block:

```python
@block(name="Evaluate", outputs=["report"])
async def evaluate(ctx: BlockContext, checkpoint) -> dict:
    checkpoint_ref = checkpoint
    checkpoint_path = await ctx.artifacts.resolve(checkpoint_ref)
    model = load_model(checkpoint_path)
    score = run_eval(model)
    await ctx.emit_metric("accuracy", score)
    return {"report": {"accuracy": score}}
```

### Structured values and forwarding

Lists, tuples (delivered as lists), and dictionaries with string keys preserve their
structure as typed metadata. Bulk Python values are stored as blob leaves. The
consumer recursively hydrates those leaves before invocation; `ArtifactRef` leaves
stay references until explicitly loaded. `artifact.as_data()` requests data delivery.

For example, given blocks `produce` (output `bundle`) and `consume` (output `report`):

```python
@block(outputs=["report"])
async def driver(ctx: BlockContext):
    produced = produce()
    consumed = consume(batch={"items": [produced.output("bundle")], "label": "trial"})
    result = await consumed
    return {"report": result["report"]}
```

Materializing `consume` waits for `produce` to finish and forwards its durable output
identity. It does not load `produced.output("bundle")` in the driver. Awaiting
`consumed` loads the consumer's named outputs as a mapping. Await an individual
output reference before indexing or otherwise using its value in Python.

A returned output may likewise contain nested references:

```python
return {"bundle": {"images": [image_a.as_ref(), image_b.as_ref()], "scores": scores}}
```

Cache and seed reuse carry every artifact reference in these typed containers into
the destination run, rewriting repeated references consistently within each output.
Artifacts registered but not returned are not carried forward. Athena never searches
inside pickle payloads, artifact files, or historical opaque containers for references.
A Python result-loading failure does not change a successfully completed child call.

Execution values share a **1 MiB inline-data budget per operation**, across all
named inputs or outputs. Larger reference-free JSON subtrees use the existing
managed blob upload path and are decoded normally by the consumer. This applies
to block outputs, nested-call inputs, public Run inputs, and adaptive expansion
literals. Artifact and execution-output references remain visible and retain
their identity; size planning never hydrates referenced output payloads.

Explicit `BlobRef`, `ArtifactRef`, `InlineBytes`, and `EncodedValue` leaves use the
canonical value codec, preserving identity, media type, and declared codec/schema
metadata. They never become pickled wrapper objects. Explicit inline byte bodies
consume the same inline budget and raise a size error if they do not fit; they are
not automatically changed into another representation.

Run and dynamic-call inputs accept `InlineBytes` and inline `EncodedValue` bodies
with codec `bytes`, `json`, or `pickle`, subject to the SDK inline budget. New bulk
inputs require an owned, finalized upload; an `EncodedValue` with a blob body is
not a substitute for that admission. Pass ordinary Python data or an explicit
`OutputHandle` to stage bulk data, or forward `call.output(name)` / `run.output(name)`
to reuse an existing output. A manually constructed `BlobRef` is not a read capability.
Adaptive expansions require byte-backed values to be published and referenced;
they do not accept direct `InlineBytes` or `EncodedValue` literals.

The server applies the same inline planning rules when collecting map outputs,
composing workflow outputs, and preparing worker inputs. It resolves existing output
metadata without downloading referenced blobs. Large reference-free JSON subtrees
are uploaded through the existing managed-storage lifecycle; typed reference leaves
retain their identities. Each published output has its own inline allowance. Worker
input preparation shares an allowance across the attempt's named inputs.

Run output selection uses `GetRunOutput`; it does not fetch sibling outputs.
Awaiting the whole Run follows byte-bounded `ListRunOutputs` pages, then hydrates
its values. Runtime calls use the same output descriptors through
`GetRuntimeCallOutput` and `ListRuntimeCallOutputs`. Their status snapshots contain
no output values: `await call.wait()` consumes the terminal result without fetching
or decoding descriptors. Selecting or forwarding one output reads only its descriptor;
forwarding does not download its data. These reads never create blobs.

The complete execution RPC, including reference metadata and its envelope, must
fit **4 MiB**. Oversized reference-bearing metadata is rejected with a size error;
split such operations into smaller calls. The shared limits are defined in
`proto/athena/value/v1/value.proto` and generated for each language.

Server-side control evaluation has a separate cumulative budget, configured by
`ATHENA_EXPANSION_MAX_CONTROL_VALUE_BYTES` (default **10 MiB**). It counts inline
JSON, keys and container framing across the whole resolved value. Each blob
costs the larger of its downloaded size and its parsed, serialized JSON size,
using the remaining allowance. This limit does not cap ordinary bulk payloads
hydrated in a worker, and existing nesting
limits still apply.

## Credentials

Declare required secrets in the `@block` decorator and access them at runtime via `ctx.secrets`. Credentials are encrypted at rest and injected only during execution:

```python
@block(name="FetchData", outputs=["dataset"], secrets=["API_KEY"])
async def fetch_data(ctx: BlockContext) -> dict:
    key = ctx.secrets["API_KEY"]
    data = await download(api_key=key)
    return {"dataset": data}
```

Declare outputs on the decorator and return a mapping with exactly those keys.

## Cooperative Pause

Call `check_pause()` inside long-running loops to let Athena Labs pause the block between iterations without losing progress, or call `pause(reason=..., input_schema=...)` to cooperatively suspend the Run and collect a typed HITL resolution payload (accepting a JSON Schema mapping or Pydantic `BaseModel` subclass):

```python
for epoch in range(epochs):
    train_step()
    await ctx.check_pause()  # yields control if a pause was requested

decision = await ctx.pause(reason="Approve deployment", input_schema=ReviewDecision)
```

Pydantic review models use their validation schema. Give each field the same wire name
for validation and serialization, including in nested models. For example,
`approved: bool = Field(alias="accept")` uses `accept` in both directions.
The SDK rejects mismatched aliases before sending a pause or gate request.

## BlockContext API

| Method / Accessor | Description |
|---|---|
| `ctx.secrets["KEY"]` | Access declared secrets |
| `await ctx.emit_metric(name, value, step=)` | Emit one scalar metric |
| `await ctx.emit_metrics({"loss": loss, "accuracy": acc}, step=)` | Emit multiple scalar metrics |
| `await ctx.emit_progress(current, total, message=)` | Emit progress (current/total) |
| `await ctx.emit_log(message, level=, source=)` | Emit a structured log event |
| `await ctx.check_pause()` | Cooperative pause checkpoint |
| `await ctx.pause(reason=, input_schema=)` | Durably pause the Run and return validated resume input |
| `await ctx.artifacts.register(source, format=, mime_type=, name=, tags=, metadata=, connection=)` | Create a durable artifact |
| `artifact.as_ref()` / `artifact.as_data()` | Choose pointer or hydrated downstream delivery |
| `await ctx.artifacts.resolve(ref)` | Resolve a managed artifact to a local path |
| `await ctx.artifacts.load(ref)` | Load and deserialize a formatted managed artifact |
| `ctx.athena` | Attempt-scoped Runs, Run Profiles, Notes, Artifacts, Metrics, Repos, Sessions, Agents, and Inference resources |

`as_data()`, `resolve()`, and `load()` apply to managed artifacts. URI-backed external artifacts
use `as_ref()` and expose their location through `ref.uri` for code that can access the bound store
or filesystem.

## External Athena Client

Outside an executing block, connect with a Lab (`ath_lab_...`) or Team (`ath_team_...`) API key
via `await AthenaClient.connect(api_key=..., base_url=..., lab_id=..., timeout_s=...)` (reading
`ATHENA_API_KEY` and `ATHENA_API_URL` by default; `ath_mcp_...` tokens are rejected):

```python
from athena import AthenaClient

async with await AthenaClient.connect(lab_id="...") as client:
    runs_page = await client.runs.list(limit=10)
    run_id = runs_page.runs[0].id
    notes = await client.notes.list()
    artifacts = await client.artifacts.list(run_id=run_id)
    series = await client.metrics.series(run_ids=[run_id])
```

Team API keys can bind another lab with `client.lab(lab_id)` and enumerate labs via `client.labs`.
`client.runs`, `client.notes`, `client.artifacts`, `client.metrics`, `client.run_profiles`,
`client.repos`, `client.sessions`, `client.agents`, and `client.inference` all communicate over typed gRPC and work identically on both
external clients and in-block `ctx.athena`. `client.labs` is available on external clients.

## Delegating from a managed Agent

In `athena_python`, use the pre-bound client to work in the current Session.
The child inherits omitted settings and can only request narrower authority.

```python
session = await athena.sessions.current()
child = await session.agents.create()
receipt = await child.send("Review the proposed change and report regressions.")
```

Athena wakes the parent when the assignment finishes. If your next step depends on
the answer, use `turn = await receipt.wait()` and check `turn.status` and
`turn.final_text`. A completed turn can still report a failed task. The optional
text contains up to 2,048 characters of the last visible assistant answer.
Use `turn.items()` for the full answer.

Managed Agents see their parent, siblings and direct children across Sessions.
Each family handle exposes a snapshot of `status`, optional `activity` (`model`,
`tool` or `compacting`) and `active_tools`. Refresh the handle to observe changes.
You can message any immediate relative. Only your own and direct children's
history and receipt results are readable. Ask parents and siblings to reply
explicitly. Only direct children can be supervised. Stop and close still cascade.

`AgentToolCall.state` reports the observed call state when available, including
running calls. Read `AgentToolResult` for the eventual outcome.

Interactive Session and Agent mutations allocate a fresh key per invocation and
reuse it across transport retries. Executing Blocks reconstruct their keys on replay.

## Block-Scoped Athena Client

In a **meta-workflow**, a block directs an Agent in a Session during execution.
The example below creates an Agent, sends it a task, and waits for that turn.
The workflow can then evaluate the proposed change. Calling `Workflow.run()`
alone launches an independent Run. It does not assign work to an Agent.

Athena injects the canonical Repo, Session, and private Agent client into an
executing block. Agent collections paginate transparently, sending returns after
durable acceptance, and receipt waits target only the submitted turn:

```python
repo = await ctx.athena.repos.get("https://github.com/acme/training.git")
session = await ctx.athena.sessions.create(
    title="Candidate search",
    repos=[await repo.create_branch(name="candidate", from_branch="main")],
)

proposal_branch = session.repos[0].branch_name
agent = await session.agents.create(model_key="claude-opus-5")
receipt = await agent.send(
    f"""Athena prepared `{proposal_branch}` as a fresh proposal branch seeded from the
exact current head of `candidate`. Work directly in the prepared branch. After the
edit, use athena_attachment_git first with action `commit` and a concise message,
then with action `publish` and no message.""",
)
turn = await receipt.wait(timeout=None)

async for existing_agent in session.agents.list():
    print(existing_agent.id)

async for item in agent.items():
    consume(item)

async for item in turn.items():
    consume_turn_item(item)

# Stop interrupts current work but leaves the Agent open.
stop = await agent.stop(reason="operator requested")

# Close only after the Agent is quiescent, then read current state explicitly.
await agent.close()
closed = await session.agents.get(agent.id)
assert closed.closed_at is not None

# Exact lookup is the durable pointer; lookup alone does not reopen the Agent.
same_agent = await session.agents.get(closed.id)
await same_agent.resume()
resumed = await session.agents.get(same_agent.id)
assert resumed.closed_at is None
```

`model_key` is the stable model identity shown in Athena. With no `connection`,
Athena uses its platform connection. To use a team connection, pass its permanent
name, for example `connection="Acme inference"`. Athena resolves that pair to an
exact route when the Agent is created and keeps the route pinned on the Agent.

A block can register an inference endpoint for its own lab. Supply the exact
HTTP request URL, including any trajectory path. Read its credential from a
declared block secret. When introducing a model key, supply its context and
compaction limits.

```python
from athena import AgentApprovalMode

route = await ctx.athena.inference.register(
    name="Rollout sampler",
    endpoint_url=ctx.config["trajectory_url"],
    adapter="openai_chat_completions",
    auth_mode="bearer",
    credential=ctx.secrets["SAMPLER_TOKEN"],
    model_key="research-qwen",
    context_window_tokens=131072,
    auto_compact_input_tokens=100000,
    thinking_options=["low", "high"],
)
agent = await session.agents.create(
    model_route_id=route.model_route_id, thinking="low", approval_mode=AgentApprovalMode.ASK,
)
```

Each route advertises one kind of thinking control, either effort names or
token budgets. When the caller omits a choice, the server selects the first
advertised value. An empty list leaves the upstream thinking setting unset.
Use `agent = await agent.set_model(thinking="high")` to change thinking on the
currently pinned route. To switch routes, pass the new `model_route_id` and
optionally its thinking choice in the same call. After the experiment, use
`await ctx.athena.inference.disable(route.connection_id)`. The server preserves
existing turn identities and rejects future use. Lab routes are private to the
lab and stay outside the shared model picker.

Pass SDK resources directly when sending message attachments:

```python
from athena import PastedContent

workflow_ref = session.repos[0].workflow("workflows/train.py:train")
await agent.send(
    "Review these results",
    attachments=[run, run.node("train"), registered_artifact, workflow_ref],
)
await agent.send(attachments=[PastedContent("Exact text to include in context")])
```

Attachments accept `Run`, `RunNode`, `ArtifactRef`, `RegisteredArtifact`, workflows from
`SessionRepo.workflow(...)`, their `.node(...)` references, or `PastedContent`.
Workflow references resolve in that repository's current selected context and
must belong to the recipient Agent's Session and acting user. Standalone
repository workflow selectors are not Session attachment references.
`run.node(...)` identifies a root execution node in that Run's compiled graph;
`workflow_ref.node(...)` identifies a workflow definition node in the Session repository.
The SDK sends identities; the server authorizes them and records canonical
metadata with the message. Exact retries preserve that accepted projection.
Raw dictionaries and caller-authored display payloads are not accepted.

`title` is optional. If it is omitted, the server assigns a stable friendly title such as
`quiet-snail-cafe`; the generated title is returned on the `Session` object and in browser
projections. Titles are trimmed and limited to 255 characters.

Block code does not author runtime call keys or application idempotency keys on `child(...)`,
Session, Agent, or independent `Workflow.run()` operations (there is no separate `.call(...)`
authoring path; those calls derive their internal replay identity). `Run` lifecycle and overlay-gate
mutations (`pause`, `resume`, `fail`, `delete`, `kill_nodes`, `release_held_nodes`, `create_gate`, `set_gate_budget`,
`retire_gate`) accept an optional `idempotency_key` (defaulting to the block replay allocator inside
a block or `uuid4()` outside a block). Gate creation includes the complete gate definition
in its replay identity. Within a Block, note saves and deletes also derive keys automatically.
Replaying the same execution attempt returns its recorded result without duplicating a note
or revision. A new attempt can execute the same operation independently.

Within the server-owned execution scope, the SDK identifies each operation by
its authored call site, operation/target, normalized arguments, and occurrence
number **among identical requests**. Different requests have separate counters,
so changing their concurrent arrival order does not change their identities.
Counters start empty when the controller restarts; replay reconstructs the same
keys and reconnects to persisted operations. Repeated identical calls remain
separate occurrences; a retry of an existing failed child returns that failure.

Keep authored requests stable across retries. Changed arguments create a new
identity. Identical concurrent requests are distinguished only by occurrence:
which coroutine receives which result can change on replay. Include the logical
candidate or evaluation identity in the actual request when that distinction
matters. There are no caller-supplied replay scopes or keys. Bulk inputs are
serialized once before identity allocation, and those exact bytes are uploaded;
custom encoders must produce deterministic bytes across retries. Deferred output
references use producer/output identity without executing or loading the producer.

A response to a pending Agent request uses that exact request's identity.
Browser-generated user intents and transport-level request keys remain separate
internal boundaries.

To seed from an immutable Run source commit:

```python
child = await repo.create_branch(name="candidate-001", from_commit=parent_commit)
session = await ctx.athena.sessions.create(repos=[child])
```

`create_branch()` atomically creates the branch and its Athena published pointer
at an exact, accessible published commit in the same lab and repository. It
returns a `RepoSelection`, also accepted by `session.add_repos()`. It does not
push an external Git remote or materialize a checkout. Missing commits fail
explicitly; there is no branch-HEAD fallback. Another creation intent using the
same branch name conflicts. Controller replay recovers the original selection
without resetting an advanced child. The branch is mutable after creation;
preparation uses its current published revision, not a rewind to its seed.

To abandon a branch after its attachments in unarchived Sessions and unfinished
operations have been cleared:

```python
retirement = await repo.retire_branch(name="candidate-001")
print(retirement.operation_id)
print(retirement.cleanup.pending, retirement.cleanup.completed)
```

`retire_branch()` commits retirement and schedules deletion of managed checkouts,
including dirty and unpublished work. It preserves historical context identity
and repository roots; deleting the remote Git branch is separate. The typed
`RepoBranchRetirement` result contains a cleanup snapshot. Its
`retained_repository_roots` count is a subset of `completed`. Pending cleanup
continues on the server, including after disconnected endpoints reconnect.

The SDK uses its existing bounded transport retries and block replay identity.
Replay returns the original retirement with current cleanup counts even if a new
branch now uses the same name. A separate method invocation is a new operation,
not a cleanup-status poll.

`repo.create_branch(name=..., from_branch=parent)` seeds a new branch from the parent’s
Athena-published HEAD, resolved once on first creation. Replay preserves that choice.
Supply exactly one of `from_commit` or `from_branch`; missing published sources fail.
`authoring.head_sha` is the checkout's reported HEAD and may be absent; it is not
the published HEAD. Checkouts are materialized automatically when needed.

Publish local commits on an attachment checkout:

```python
attached = await session.repos[0].publish()
```

To make that commit available to a container endpoint using code-bundle transport,
call `publish(upload_code_bundle=True)`. The default is `False`. The same option on
Publish-and-Run covers the root repository commit, including one already published.

Reconcile an existing clean checkout with its canonical remote branch:

```python
attached = await attached.reconcile(mode="ff_only")
print(attached.authoring.head_sha)
# If the controller already knows the intended remote SHA:
attached = await attached.reconcile(
    mode="ff_only", expected_remote_head_sha=remote_sha,
)
```

`ff_only` rejects a checkout with local commits ahead of or diverged from the
remote. Use `merge` to merge remote changes or `rebase` to replay local commits
onto them; both require the normal Git identity setup when creating commits.
Conflicts fail the operation, with an abort attempted to restore the checkout.
The optional expected SHA is checked against the fetched remote head before
mutation. Reconciliation requires materialization, returns a fresh `SessionRepo`
snapshot, and schedules discovery refresh; it does not publish local commits.
It is a direct Git mutation with no automatic replay after transport failure.
Inspect the checkout before retrying an uncertain result.

Agent-authored changes are committed with a message and then published without a
message.

`agent.items()` and `turn.items()` expose only the typed, durable, user-visible
transcript projection. They are not live watches or raw event/trace access.
Canonical values decode to ordinary Python primitives where lossless; inline
bytes, opaque blobs, encoded values, and artifacts remain explicit
`InlineBytes`, `BlobRef`, `EncodedValue`, and `ArtifactRef` wrappers rather than
generated Protobuf messages or implicitly fetched bulk data.

`agent.stop()` durably requests interruption of work active at admission time;
it does not close the Agent or prevent later messages and wakes. `agent.close()`
is a synchronous lifecycle mutation that requires the Agent to have no active or
queued agent work. While closed, that exact Agent rejects new ingress and cannot
receive gate wakes, but it remains readable through `session.agents.get(agent_id)`
and `agent.items()`. Only explicit `agent.resume()` reopens it. Closing one Agent
does not disable a Session policy that is defined to create a different fresh
Agent.

### Independent Runs

`Workflow.run()` returns a durable `Run` handle. Lifecycle reads return an
immutable `RunSnapshot`; outputs and metrics have focused accessors:

```python
run = await candidate.workflow("workflows/evaluate.py:evaluate").run(profile=None)

snapshot = await run.wait(timeout=3600)
outputs = await run
fitness = await run.metric("fitness")

print(snapshot.status, snapshot.is_terminal)
print(snapshot.source.repo_url)
print(snapshot.source.branch_name, snapshot.source.commit_sha)
```

This evaluation passes `profile=None` because the controller polls the Run directly and does not
need profile gates or agent wakes.

`RunSnapshot` carries `id`, `lab_id`, `workflow_key`, `status`, `is_terminal`,
`failure`, `held_node_ids`, `pause_review_id`, `pause_input_schema`, `held_review_ids`, `held_input_schemas`, `created_at`, `started_at`, `completed_at`, and
`source`. Its `source` contains `repo_url`, `branch_name`, and `commit_sha` for
that observation. `run.source` is the latest source observed by the handle.

Use `status()` for a current snapshot, `wait()` for a terminal snapshot,
`await run` for hydrated named outputs, `metric(name)` for the latest metric,
and `pause()`, `resume(expected_review_id=snapshot.pause_review_id, input=...)`, `kill()`, `kill_nodes(...)`, or
`release_held_nodes(nodes, expected_review_ids={n: snapshot.held_review_ids[n] for n in nodes}, input=...)` for lifecycle controls. Both external and in-block clients also expose
`runs.list(...)`, `run.fail(error_message=...)`, `run.delete()`, `run.events(...)`, `run.watch_events(...)`, and runtime overlay gate methods
(`create_gate`, `list_gates`, `get_gate`, `set_gate_budget`, `retire_gate`, `list_gate_firings`). When selecting a saved Run Profile, `RunProfileSelection.saved(profile_id, overrides=...)`
merges inline overrides on top of the saved profile. On Agents, `session.agents.create(...)` accepts
`role=` (`AgentAuthority | BuiltInLabRole`) and `memory_namespaces=`, and existing Agents expose
`set_role(...)` and `set_memory_namespaces(...)`.

Block calls, workflow calls, and Run handles use `.output(name)` to select an
output reference. This also applies during static workflow construction, including
outputs from `map_each`, `choose`, and `loop_until`. Output names are passed as
strings, so names such as `"output"` or `"wait"` do not conflict with handle methods.

Runtime calls and Run handles share the same completion and value-loading contract:

| Operation | Block or workflow call | Independent Run |
| --- | --- | --- |
| Wait for terminal status without loading outputs | `await call.wait()` | `await run.wait()` |
| Wait for success and load all outputs | `await call` | `await run` |
| Load one named output | `await call.output("x")` | `await run.output("x")` |
| Forward an output without loading it | `call.output("x")` | `run.output("x")` |

Awaiting the whole handle returns an immutable mapping of loaded values; access
those values by key, for example `outputs["x"]` after `outputs = await call`.
Handle attribute and subscript output selectors are not supported.

To expand a child workflow dynamically from a block, return its selected output
without awaiting:

```python
@block(outputs=["report"])
async def driver(ctx: BlockContext, dataset):
    child = analysis_workflow(dataset=dataset)
    return {"report": child.output("report")}
```

The runtime turns the deferred call into a graph expansion in the same Run. The
same pattern works for child blocks. Select named outputs in the returned mapping;
returning a call handle directly does not describe that mapping.

Status waits report `succeeded`, `failed`, or `killed`; value-loading awaits raise
on failure or termination. `CallSnapshot` contains the call ID, status, and optional
`CallFailure` details. A cancelled waiter leaves the durable execution running.
Use `asyncio.timeout(...)` to bound a value-loading await. The Run launch itself
remains separate: `run = await workflow.run(...)` returns its handle.

Execution retry settings belong to the Run Profile's `execution.defaults.placement`
and ordered execution overrides, and are captured when the Run launches:

- `system_retry_limit` defaults to 2 and permits replacement execution after eligible
  infrastructure failures, such as lost ownership after reconnect grace expires.
- `block_retry_limit` defaults to 0. A positive value explicitly permits rerunning a
  block after its reported failure. Restarting a block begins its code again;
  checkpoint loading and safe external side effects remain the block's responsibility.

Both execution retry categories use the same server redispatch mechanism, with
separate durable counters. Redispatch retains the logical attempt ID and its runtime
calls. A failed existing child call still returns that failure on replay.

SDK retries preserve the current execution. Eligible Run-scoped operations,
including `ctx.athena` resource calls and resumable watches, share the captured
`runner_reconnect_grace_s` policy duration. Each interrupted operation starts its
own recovery timer; it does not renew the runner's connection or ownership lease.
Standalone requests use at most three total attempts within their caller/default
request deadline (60 seconds by default). Recovery uses exponential backoff with
jitter, capped at 30 seconds and bounded by remaining time.

Only replay-safe operations retry; requests retain their operation identity.
Permanent failures, cancellation, and revoked ownership stop recovery. Exhaustion
preserves the original cause and cannot obtain a new budget from an enclosing
SDK helper. The SDK never reruns training. An uncaught SDK failure reaches the
block failure path, where only the captured block retry policy can authorize
another execution.

The `athena.sdk.retry` logger records local recovery start, periodic progress,
success, and exhaustion, including operation, attempts, elapsed time, next delay,
and cause. Execution retry history is durable in the existing attempt inspection
views (`recovery.retry_count`, category counters, and `recovery.retries`). The DAG
node shows only the combined execution retry count; SDK request retries are excluded.

Run waits reconnect after recoverable watch interruptions, using capped backoff
and fresh versioned snapshots. Non-retryable service failures and protocol errors still raise.
Run watches and worker streams share the gRPC failure classifier: a structured
server failure owns retryability, while an unstructured transport interruption
can be retried only by a resumable operation that preserves its identity. This
does not authorize replaying arbitrary unary mutations. Worker assignment
recovery includes its first reconnect attempt in the task's reconnect-grace
budget and cancels the pending stream when that budget expires.

Cooperative pause checkpoints poll the worker's explicit task readiness. A healthy
`waiting` response ends transport recovery; the SDK waits for the server-provided
interval before observing again. Pauses and node holds can therefore outlast the
reconnect grace without failing the worker. Transport failures, including deadlines,
remain bounded by that grace, and cancellation interrupts a paused checkpoint.

To pass a Run's public output into another independent Run, select
the output reference without downloading its value:

```python
producer = await candidate.workflow("workflows/produce.py:produce").run(profile=None)
consumer = await candidate.workflow("workflows/consume.py:consume").run(
    dataset=producer.output("dataset"),
    profile=None,
)
values = await consumer  # Hydrates the consumer's named outputs.
```

`Run.output(name)` returns a symbolic `RunOutputRef` immediately. The consuming
`.run(...)` waits for the producer to succeed, resolves the durable output ID
without downloading its value, then launches the consumer. `await run.output(name)`
loads that named output; `await run` loads all named outputs.

Block call outputs and Run outputs use the same reference-forwarding boundary,
including references nested inside lists and dictionaries:

```python
# Inside an executing async block:
training = train(dataset=dataset)  # CallHandle, within the current Run
evaluation = await candidate.workflow("workflows/evaluate.py:evaluate").run(
    checkpoint=training.output("checkpoint"),
    profile=None,
)
report = summarize(metrics=evaluation.output("metrics"))
metrics = await evaluation.output("metrics")  # Explicitly load only metrics.
return {"report": (await report)["report"]}
```

The training checkpoint need not be a published workflow output to become a Run
input. An action can forward available outputs and artifacts from any Run in its
lab, subject to the launch principal's current permissions. The source Run need
not have been launched by that action. Returned graph expansions use the same
authorization rule.

Inputs and returns share automatic encoding: supported scalar values and containers
remain typed, references retain their identities, and opaque Python leaves become
managed blobs. The Run API stages opaque inputs before admitting the Run. For
example, a set can be an input without the caller serializing it manually:

```python
evaluation = await candidate.workflow("workflows/evaluate.py:evaluate").run(
    labels={"sand", "shale"},
    profile=None,
)
```

For explicit serialization, use `OutputHandle.from_data(value, format="pickle")`
from `athena.output_handle` (also `"json"` or `"bytes"`). This works for block
returns, dynamic block inputs, and Run inputs. Explicit serialization makes the
wrapped value opaque: references hidden inside it are not rewritten or forwarded
as dependencies. Custom Python objects require compatible classes and dependencies
in the consuming environment.

## Config

Blocks use Hydra-backed `ConfigRef` values. Discovery passes Hydra's exact composed mapping to
`ctx.config`; it does not unwrap directory-named keys or pass config values as block arguments.
Parameters after `ctx` remain workflow-wired dataflow inputs. Hydra owns composition and
interpolation, while per-run block overrides live under exact root node IDs in
`RunProfile.config.overrides`, using `node` patterns or exact `block` references and a `values` mapping. Matching entries deep-merge in document order over the discovered config, including for dynamic children.

```python
from athena import ConfigRef, block

@block(
    config=ConfigRef(
        search_path="configs",
        config_name="train",
    )
)
async def train(ctx):
    epochs = ctx.config["epochs"]
```

`config_name` is relative to `search_path`. For a flat mapping from
`configs/blocks/train.yaml`, use `search_path="configs/blocks"` and
`config_name="train"`. Using `search_path="configs"` with
`config_name="blocks/train"` intentionally follows Hydra package semantics and can produce a
top-level `blocks` key.

See the [config docs](https://buildathena.dev/docs/features/config) for discovery and launch layers.

## Documentation

- [Getting Started](https://buildathena.dev/docs/setup) — installation and first workflow
- [SDK Reference](https://buildathena.dev/docs/sdk) — decorators, config, and discovery
- [Generated Python API Reference](./API_REFERENCE.md) — exact public signatures, types, and defaults
- [BlockContext API](https://buildathena.dev/docs/sdk/block-context) — full method reference
- [Research Workflows](https://buildathena.dev/docs/features/research-workflows) — a brain MRI study with agent-authored workflows and blind review
- [Agents and Runs](https://buildathena.dev/docs/sdk/evolutionary) — programmatic Session, Agent, and Run operations
- [Features](https://buildathena.dev/docs/features) — gates, inspectors, caching, and more
- [knowledge-base/current/architecture/sdk.md](../../../knowledge-base/current/architecture/sdk.md) — internal architecture and implementation reference

## License

Licensed under [Apache-2.0](LICENSE). Copyright 2026 Athena Labs Research Inc.
