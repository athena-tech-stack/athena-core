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
