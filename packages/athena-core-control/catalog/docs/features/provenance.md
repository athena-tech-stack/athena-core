# Provenance

Athena pins every run to exact resolved commits, computes deterministic machine-agnostic cache keys, and lets you seed outputs from prior runs with full lineage.

## Commit-Pinned Runs & Published Revisions

<!-- slot:git-pinning -->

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

<!-- slot:caching-hit -->

### Resolution Policy

A [Run Profile](/docs/features/config#run-profiles) can set `resolution` per node. The default cache policy reuses matching work and runs the node on a miss. Execute mode is useful for a fresh measurement. Seeding selects specific prior outputs, for example to keep the training dataset fixed across experiments.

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

<!-- slot:caching-seed -->

### Which Artifacts Reuse Carries Forward

| Source output | New run after cache reuse or seeding |
| --- | --- |
| Direct `artifact.as_ref()` / `artifact.as_data()` | New output referencing the original artifact and producer |
| Typed list or dict with artifact refs | Preserves artifact references at every nesting level |
| Opaque payload with hidden refs | Reused unchanged; hidden refs are not rewritten |
| Registered artifact not linked to an output | Not carried forward |

> **Tip:** Keep data download blocks separate so they cache independently. Use config overrides instead of code edits for hyperparameter sweeps. That avoids code churn, but changed config values still produce new cache keys.
