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

For artifact lineage, retention, and cross-machine reuse, see [Metrics, Artifacts & Inspectors](/docs/features/inspectors#artifacts).
