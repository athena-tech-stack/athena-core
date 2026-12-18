# Gates

Durable control-plane policies that watch typed run events and automatically hold, pause, resume, kill, start runs, wake a private Agent, or dispatch an external webhook.

Gates run in the control plane independently of block code. Define launch gates in a [Run Profile](/docs/features/config#run-profiles) or add runtime gates through an Agent or the API. The Run overlay shows firing history and lets you change budgets.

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

<!-- slot:gates-hold -->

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
