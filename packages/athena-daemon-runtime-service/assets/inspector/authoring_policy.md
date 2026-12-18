# Athena Inspector Authoring

## Package contract

Choose one package form. Directory name identifies the inspector; optional `manifest.json`
supplies fallback `name`, `display_name`, `description`, and `multi_run`. Git versions source.

```text
# Source-backed inspector (preferred for authoring)
athenalabs/inspectors/<name>/
├── manifest.json
└── src/
    ├── index.html
    └── inspector.js

# Prebuilt static inspector
athenalabs/inspectors/<name>/
├── manifest.json
└── dist/
    └── index.html
```

Source-backed `src/index.html` requires `<!-- LIB -->` outside `<script>` tags for the
release-matched runtime. Optional, nonempty `src/inspector.js` also requires `<!-- APP -->`
outside `<script>` tags in that HTML for application-code injection.

Endpoint preparation builds `src/` into `dist/index.html` independently of Python discovery.
Use `athena_get_discovery` with `view="inspectors"` to explicitly refresh inspectors
without scanning blocks or workflows.
Asset requests only read prepared bundles. Edit `src/`; static packages receive no source injection.
On failure, `bundle_revision` retains the last success, including after a revert. Dismiss reveals
an already-loaded successful frame; it neither retries nor clears the build failure.

Minimal source-backed inspector:

```html
<!-- athenalabs/inspectors/example/src/index.html -->
<!doctype html>
<html>
  <head>
    <meta charset="utf-8">
    <title>Example inspector</title>
    <!-- LIB -->
  </head>
  <body>
    <main id="root"></main>
    <!-- APP -->
  </body>
</html>
```

Keep `athena.render` targets empty in source HTML.

## Embedded runtime

Source-backed inspectors receive one release-matched browser runtime through `<!-- LIB -->`.
Do not import, copy, or vendor these globals into the package:

- `window.athena` exposes `h`, `html`, `render`, `useState`, `useEffect`, `useRef`, `useMemo`,
  `useCallback`, and `useReducer` from the embedded Preact runtime.
- Theme variables are automatic; `injectBaseStyles()` is an optional baseline. Use
  `readTheme(element)` for effective tokens in custom drawing. Packages may override
  `--athena-inspector-*` or supply local CSS without changing the bridge contract.
- `AthenaBridge` and its hooks own admitted run, artifact, metric, event, saved-state, and error
  communication with the parent application.
- Load `athena:inspector-visualization` when composing layouts or using charts, shared UI,
  or the optional Three.js extension.

Use the generated public contracts below. Other runtime helpers are private.

## Bridge lifecycle

Inspectors use a separate origin without application DOM, cookies, storage, or control-plane API
access. Use only the release-matched bridge for data/state; never reach through `window.parent`,
construct Athena API URLs, or use application storage. Relative assets, canvas/WebGL, and optional
`three.min.js` are supported. Bundle third-party libraries locally or prebuild; source injection
neither installs npm dependencies nor bundles imports.

Use one bridge. In plain DOM code, register `init` handlers before calling `ready()` once.
In Preact, use `useBridge()` and `useInit()`; render with `athena.html` and `athena.render`.
Wait for init before querying. `useInit()` keeps run names/statuses current without restarting
subscriptions. Run context is compact; request an admitted Run's persisted launch configuration
with `getRunProfile()` only when needed. `init.inputs` configures the inspector itself.

The parent owns authorization, shared fetching, caching, refreshes, bounded retries, and
Retry-After waits. Use provided hooks or bridge subscriptions; do not add retry loops or download
caches. Rate limits are shared across inspectors/tabs for the same user, method, and route;
remounting or reloading does not reset them. Clean up direct subscriptions and cancel abandoned
reads. Hidden inspectors remain active;
session switches dispose frames. Browser byte caches survive with fresh authorization on reuse;
identity changes clear them.

## Live projection model

Derive every dynamic value from bridge data for the admitted runs. Never simulate scientific
values, curves, artifacts, or success states, or present placeholders as results.

Keep loading/empty/error states distinct. Show loading only while fetching without current-selection data;
retain usable content during background refreshes and label any previous-selection data.
Fetch by stable run/artifact identity, not every render or equivalent init update. On selection
changes, remove deselected data, retain still-selected data, and load additions without remounting
the view. Prevent obsolete async results from replacing the current selection.

Prefer live hooks: `useMetricSeries()` for metrics and `useArtifacts()` for artifact metadata.
Use `selection: "latest_per_run"` with narrow filters for latest-only views; fetch contents
separately. Poll only without a live source; snapshot-only views require unchanging
data or no exposed live event. Stop unused subscriptions when switching data sources.

Resolve artifacts by tags or `metadata.role`; use exact `node_id` or `target` to narrow catalog
queries before pagination. Scope includes admitted-run outputs, persisted resolved inputs, and
live output references. Inputs grant exact artifact access, not access to the producer's other artifacts.
Arbitrary IDs in inspector inputs or opaque payloads grant nothing. Cache/seed reuse preserves original IDs; no artifact copies are created.
Do not return or re-register inputs solely for inspection. Artifact `run_id`/`node_id` identify the
producer; `matched_run_id` identifies the queried run.

Fetch only what is rendered and reuse loaded data across views. Metric discovery follows all
pages; paginate artifact history deliberately. Sample and byte limits still apply. Avoid repeated
broad queries or downloading bodies to choose the newest artifact. Retain unchanged artifact
results; debounce hover/slider previews and revoke object URLs on cleanup.
Produce compact summaries/images through declared outputs and retain full
scientific data separately. Prefer coherent inspection artifacts over hundreds of tiny files.
The 16 MiB cap applies to each whole-content fetch; parsed JSON and decoded images may use more
memory. Managed and signable GCS/S3 artifacts are readable; `file://` rejects with
`artifact_reference_only`, so publish a managed preview. Save UI preferences, not datasets.

## Diagnostics and verification

`reportError(error, recoverable)` defaults to recoverable; terminal failures use Retry. Shared hooks
end failed loading while retaining usable content. Uncaught errors/rejections use the same local
presentation, even before readiness. Only the owner's workspace overlay retains bounded diagnostics;
standalone pages show errors locally. Use `athena_inspector({action: "list"})` for attached identities,
then `inspect` with `inspector_id` for metadata, build observations, and diagnostics; follow detail
paths. Reads neither build nor contact endpoints; observations prove neither health nor correctness.

The parent retains 200 local User Timing observations (`athena.inspector.*`) for reads, durations,
retries, and cache hits/misses/evictions. Read `performance.getEntriesByType("measure")`;
these observations are not uploaded.

After authoring either package form, call `athena_get_discovery(source_id=..., view="inspectors")`.
Follow `next_offset` and diagnostic `details[].path`. Verify `entry` is `dist/index.html`,
`bundle_revision` exists, `build_status` is `succeeded`, and `build_error` is empty. A retained
revision alone is not success; these checks verify preparation, not rendering.

Verify readability during initial authoring and visual refinement. Rebuild, load the current bundle
with available browser tooling, wait for initialization/data, exercise controls, and inspect narrow
and wide screenshots. Fix clipping, overflow, unreadable text, and excessive secondary copy before
completion. For CSS changes, reload and check affected computed styles and rendering; source/build
success does not prove styles applied.

Local harnesses may supply bridge fixtures only in the test page. Preserve production runtime/style
order; never ship fixtures. Distinguish build preparation, fixture rendering/interactions, and live
Athena integration with admitted runs/artifacts in verification reports. Previews do not prove live
artifact access. If browser checks are unavailable, run available checks and state the limitation;
ask the user only about remaining visual uncertainty tools cannot resolve.

Trace every dynamic value to its bridge response and every fetched metric/artifact to rendered
state. Test executed/cached/seeded access and unrelated-artifact exclusion.

## Authoring rules

- Use plain DOM for compact interfaces or the embedded Preact runtime for component state.
- Follow visual precedent: user-supplied design, existing repository inspector design, then Athena's theme.
- Use concise titles/labels, secondary run identity, and truncated long values to keep controls, legends and plots readable.
- Preserve controls, data, and interactions during visual refinements unless behavior changes are requested.
- Keep reusable components in the SDK and package-specific presentation in the inspector.
- Keep browser presentation in the inspector and durable run/artifact interpretation in server projections.
