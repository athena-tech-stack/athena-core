# Metrics, Artifacts & Inspectors

Durable artifacts with lineage and browser-based views that sit on top of a run to visualize metrics, artifacts, and live state without changing the structural workflow.

## Artifacts {#artifacts}

Durable, named outputs with stable identity, lineage, and cross-machine access. Use ordinary return values for lightweight wiring and artifacts for datasets, checkpoints, plots, and reports you want to inspect, compare, or reuse.

### Managed vs External

Both carry identity, MIME/format metadata, annotations, and lineage—only where bytes live (Athena-managed storage or external URI) differs:

- **Managed artifact:** Bytes live in Athena-managed storage and are materialized automatically onto any executing machine.
- **External artifact:** Athena records the external URI and metadata without copying bytes. Deleting the artifact removes Athena's record and lineage, never the external object.

### Lineage

<!-- slot:artifacts-lineage -->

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

<!-- slot:inspector-examples -->

## Debug With Directives

Inspectors are normal agent-editable UI. Attach an existing inspector and describe what needs to change:

> **Directive:** I can't see that image. Make the preview fit cleanly, add zoom, and show the original resolution.

> **Directive:** This chart is hard to read. Label the axes, separate baseline vs current run, and make the hover state show exact values.

## Live Runtime Flow

<!-- slot:inspectors-flow -->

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
