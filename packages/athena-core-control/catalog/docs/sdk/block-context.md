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

Emit one scalar metric event. Metric names are case-sensitive and preserved exactly: use 1–255 ASCII letters, digits, `/`, `_`, `.`, or `-` (spaces, other characters, and nonfinite values raise `ValueError`). Use the same exact name in metric queries and gate predicates. Metrics stream to the UI in real time and can trigger [Gates](/docs/features/gates).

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
