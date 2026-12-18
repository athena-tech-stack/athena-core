# Runs

<!-- Generated from packages/athena-core-control/catalog/http_api/openapi.json. Do not edit. -->

## Endpoints

| Method | Path | Summary |
| --- | --- | --- |
| `GET` | `/api/v1/labs/{lab_id}/runs` | List runs in a lab |
| `POST` | `/api/v1/labs/{lab_id}/runs` | Create a run |
| `POST` | `/api/v1/labs/{lab_id}/runs/prepare-and-start` | Prepare and start a run |
| `POST` | `/api/v1/labs/{lab_id}/runs/preview` | Preview a run launch |
| `GET` | `/api/v1/runs/{run_id}` | Get a run by ID |
| `DELETE` | `/api/v1/runs/{run_id}` | Delete a run |
| `POST` | `/api/v1/runs/{run_id}/fail` | Mark a run as failed |
| `GET` | `/api/v1/runs/{run_id}/inspect` | Inspect a run in detail |
| `POST` | `/api/v1/runs/{run_id}/kill-nodes` | Kill active nodes in a run |
| `POST` | `/api/v1/runs/{run_id}/pause` | Pause a running workflow |
| `POST` | `/api/v1/runs/{run_id}/release-nodes` | Release gated or held nodes in a run |
| `POST` | `/api/v1/runs/{run_id}/resume` | Resume a paused run |
| `POST` | `/api/v1/runs/{run_id}/start` | Start a created run |

## `GET /api/v1/labs/{lab_id}/runs`

**List runs in a lab**

List workflow runs in a lab with optional status, scope, and pagination filters.

#### Responses

- `200` — [`BrowserRunListResponse`](#browserrunlistresponse)
- `default` — [`ApiErrorEnvelope`](#apierrorenvelope)

#### Example

```bash
curl -X GET "https://buildathena.dev/api/v1/labs/{lab_id}/runs" \
  -H "Authorization: Bearer $ATHENA_API_KEY"
```

## `POST /api/v1/labs/{lab_id}/runs`

**Create a run**

Create a new workflow run in a lab from a published commit or branch.

#### Request Body (`application/json`)

Schema: [`BrowserCreateRunRequestBody`](#browsercreaterunrequestbody)

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `idempotency_key` | `string` | yes | Stable key for retries of the same launch intent. Required when creating a run; preview does not create one. |
| `inputs` | `object` | no | Named RuntimeInput values in ProtoJSON form, for example `{"count":{"newValue":{"integerDecimal":"26"}}}`. |
| `launch_transcript_id` | `string` (uuid) | no | Optional exact Agent UUID used as private launch provenance and the default wake target. |
| `name` | `string` \| `null` | no | Optional display name for the run. |
| `run_profile` | `object` \| `null` | no | Omit for the default profile, use null for no profile, or select `{"source":"saved","profile_id":"<uuid>"}` or `{"source":"inline","document":{...}}`. |
| `workflow` | [`RootWorkflowSelector`](#rootworkflowselector) | yes | Select a workflow from an attachment, a published branch, or an exact published commit. |

#### Responses

- `201` — [`BrowserRunDetailBaseResponse`](#browserrundetailbaseresponse)
- `default` — [`ApiErrorEnvelope`](#apierrorenvelope)

#### Example

```bash
curl -X POST "https://buildathena.dev/api/v1/labs/{lab_id}/runs" \
  -H "Authorization: Bearer $ATHENA_API_KEY" \
  -H "Content-Type: application/json" \
  -d '{
  "idempotency_key": "train-launch-1",
  "workflow": {
    "branch_name": "main",
    "repo_url": "https://github.com/example/workflows.git",
    "workflow_key": "workflows/train.py:run"
  }
}'
```

## `POST /api/v1/labs/{lab_id}/runs/prepare-and-start`

**Prepare and start a run**

Prepare, compile, and immediately start a workflow run in a lab.

#### Request Body (`application/json`)

Schema: [`BrowserPrepareRunRequestBody`](#browserpreparerunrequestbody)

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `idempotency_key` | `string` | yes | Stable key for retries of the same launch intent. Required when creating a run; preview does not create one. |
| `inputs` | `object` | no | Named RuntimeInput values in ProtoJSON form, for example `{"count":{"newValue":{"integerDecimal":"26"}}}`. |
| `launch_transcript_id` | `string` (uuid) | no | Optional exact Agent UUID used as private launch provenance and the default wake target. |
| `name` | `string` \| `null` | no | Optional display name for the run. |
| `run_profile` | `object` \| `null` | no | Omit for the default profile, use null for no profile, or select `{"source":"saved","profile_id":"<uuid>"}` or `{"source":"inline","document":{...}}`. |
| `upload_code_bundle` | `boolean` | no | Upload or reuse a code bundle for the exact root repository commit. |
| `workflow` | [`RootWorkflowSelector`](#rootworkflowselector) | yes | Select a workflow from an attachment, a published branch, or an exact published commit. |

#### Responses

- `201` — [`BrowserRunDetailBaseResponse`](#browserrundetailbaseresponse)
- `default` — [`ApiErrorEnvelope`](#apierrorenvelope)

#### Example

```bash
curl -X POST "https://buildathena.dev/api/v1/labs/{lab_id}/runs/prepare-and-start" \
  -H "Authorization: Bearer $ATHENA_API_KEY" \
  -H "Content-Type: application/json" \
  -d '{
  "idempotency_key": "train-launch-1",
  "workflow": {
    "branch_name": "main",
    "repo_url": "https://github.com/example/workflows.git",
    "workflow_key": "workflows/train.py:run"
  }
}'
```

## `POST /api/v1/labs/{lab_id}/runs/preview`

**Preview a run launch**

Validate workflow discovery, placement, and inputs for a candidate run without creating it.

#### Request Body (`application/json`)

Schema: [`BrowserLaunchRequestBody`](#browserlaunchrequestbody)

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `idempotency_key` | `string` | no | Stable key for retries of the same launch intent. Required when creating a run; preview does not create one. |
| `inputs` | `object` | no | Named RuntimeInput values in ProtoJSON form, for example `{"count":{"newValue":{"integerDecimal":"26"}}}`. |
| `launch_transcript_id` | `string` (uuid) | no | Optional exact Agent UUID used as private launch provenance and the default wake target. |
| `name` | `string` \| `null` | no | Optional display name for the run. |
| `run_profile` | `object` \| `null` | no | Omit for the default profile, use null for no profile, or select `{"source":"saved","profile_id":"<uuid>"}` or `{"source":"inline","document":{...}}`. |
| `workflow` | [`RootWorkflowSelector`](#rootworkflowselector) | yes | Select a workflow from an attachment, a published branch, or an exact published commit. |

#### Responses

- `200` — [`BrowserRunPreviewResponse`](#browserrunpreviewresponse)
- `default` — [`ApiErrorEnvelope`](#apierrorenvelope)

#### Example

```bash
curl -X POST "https://buildathena.dev/api/v1/labs/{lab_id}/runs/preview" \
  -H "Authorization: Bearer $ATHENA_API_KEY" \
  -H "Content-Type: application/json" \
  -d '{
  "idempotency_key": "train-launch-1",
  "workflow": {
    "branch_name": "main",
    "repo_url": "https://github.com/example/workflows.git",
    "workflow_key": "workflows/train.py:run"
  }
}'
```

## `GET /api/v1/runs/{run_id}`

**Get a run by ID**

Retrieve durable status, DAG structure, and node summary for a run.

#### Responses

- `200` — [`BrowserRunDetailResponse`](#browserrundetailresponse)
- `default` — [`ApiErrorEnvelope`](#apierrorenvelope)

#### Example

```bash
curl -X GET "https://buildathena.dev/api/v1/runs/{run_id}" \
  -H "Authorization: Bearer $ATHENA_API_KEY"
```

## `DELETE /api/v1/runs/{run_id}`

**Delete a run**

Delete a completed or failed run and its owned metadata.

#### Responses

- `200` — [`DeleteRunResponse`](#deleterunresponse)
- `default` — [`ApiErrorEnvelope`](#apierrorenvelope)

#### Example

```bash
curl -X DELETE "https://buildathena.dev/api/v1/runs/{run_id}" \
  -H "Authorization: Bearer $ATHENA_API_KEY"
```

## `POST /api/v1/runs/{run_id}/fail`

**Mark a run as failed**

Abort an active run and transition it to the failed terminal state.

#### Request Body (`application/json`)

Schema: [`FailRunBody`](#failrunbody)

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `error_message` | `string` \| `null` | no |  |

#### Responses

- `200` — [`BrowserRunControlStateResponse`](#browserruncontrolstateresponse)
- `default` — [`ApiErrorEnvelope`](#apierrorenvelope)

#### Example

```bash
curl -X POST "https://buildathena.dev/api/v1/runs/{run_id}/fail" \
  -H "Authorization: Bearer $ATHENA_API_KEY" \
  -H "Content-Type: application/json" \
  -d '{
  "error_message": null
}'
```

## `GET /api/v1/runs/{run_id}/inspect`

**Inspect a run in detail**

Retrieve full node status, attempts, diagnostics, and outputs for a run.

#### Responses

- `200` — [`BrowserRunInspectResponse`](#browserruninspectresponse)
- `default` — [`ApiErrorEnvelope`](#apierrorenvelope)

#### Example

```bash
curl -X GET "https://buildathena.dev/api/v1/runs/{run_id}/inspect" \
  -H "Authorization: Bearer $ATHENA_API_KEY"
```

## `POST /api/v1/runs/{run_id}/kill-nodes`

**Kill active nodes in a run**

Terminate one or more running nodes in a workflow run.

#### Request Body (`application/json`)

Schema: [`NodeIdsBody`](#nodeidsbody)

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `node_ids` | array<`string`> | yes |  |

#### Responses

- `200` — [`KillNodesResponse`](#killnodesresponse)
- `default` — [`ApiErrorEnvelope`](#apierrorenvelope)

#### Example

```bash
curl -X POST "https://buildathena.dev/api/v1/runs/{run_id}/kill-nodes" \
  -H "Authorization: Bearer $ATHENA_API_KEY" \
  -H "Content-Type: application/json" \
  -d '{
  "node_ids": [
    "string"
  ]
}'
```

## `POST /api/v1/runs/{run_id}/pause`

**Pause a running workflow**

Pause dispatch of new attempts for an active run.

#### Responses

- `200` — [`BrowserRunControlStateResponse`](#browserruncontrolstateresponse)
- `default` — [`ApiErrorEnvelope`](#apierrorenvelope)

#### Example

```bash
curl -X POST "https://buildathena.dev/api/v1/runs/{run_id}/pause" \
  -H "Authorization: Bearer $ATHENA_API_KEY"
```

## `POST /api/v1/runs/{run_id}/release-nodes`

**Release gated or held nodes in a run**

Release held nodes so the run scheduler can dispatch them.

#### Request Body (`application/json`)

Schema: [`ReleaseNodesBody`](#releasenodesbody)

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `expected_review_ids` | `object` | yes |  |
| `input` | JSON (schema unspecified) | no |  |
| `node_ids` | array<`string`> | yes |  |

#### Responses

- `200` — [`BrowserRunControlStateResponse`](#browserruncontrolstateresponse)
- `default` — [`ApiErrorEnvelope`](#apierrorenvelope)

#### Example

```bash
curl -X POST "https://buildathena.dev/api/v1/runs/{run_id}/release-nodes" \
  -H "Authorization: Bearer $ATHENA_API_KEY" \
  -H "Content-Type: application/json" \
  -d '{
  "expected_review_ids": {},
  "input": null,
  "node_ids": [
    "string"
  ]
}'
```

## `POST /api/v1/runs/{run_id}/resume`

**Resume a paused run**

Resume scheduling and execution for a paused run.

#### Request Body (`application/json`)

Schema: [`ResumeRunBody`](#resumerunbody)

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `expected_review_id` | `string` | yes |  |
| `input` | JSON (schema unspecified) | no |  |

#### Responses

- `200` — [`BrowserRunControlStateResponse`](#browserruncontrolstateresponse)
- `default` — [`ApiErrorEnvelope`](#apierrorenvelope)

#### Example

```bash
curl -X POST "https://buildathena.dev/api/v1/runs/{run_id}/resume" \
  -H "Authorization: Bearer $ATHENA_API_KEY" \
  -H "Content-Type: application/json" \
  -d '{
  "expected_review_id": "string",
  "input": null
}'
```

## `POST /api/v1/runs/{run_id}/start`

**Start a created run**

Start a workflow run that is in the created state.

#### Responses

- `200` — [`BrowserRunControlStateResponse`](#browserruncontrolstateresponse)
- `default` — [`ApiErrorEnvelope`](#apierrorenvelope)

#### Example

```bash
curl -X POST "https://buildathena.dev/api/v1/runs/{run_id}/start" \
  -H "Authorization: Bearer $ATHENA_API_KEY"
```

## Schemas

### `ApiErrorEnvelope`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `code` | `string` | yes | Machine-readable failure classification (e.g. `invalid_argument`, `unauthenticated`, `permission_denied`, `not_found`). |
| `detail` | `string` | yes | Human-readable error message. |
| `retryable` | `boolean` | yes | Whether retrying the request may succeed. |

### `AttachmentRootWorkflowSelector`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `source_id` | `string` | yes |  |
| `workflow_key` | `string` | yes |  |

### `AttachmentSourceRevision`

**Variant 1**

Schema: `object`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `is_dirty` | `boolean` | yes |  |
| `observed_head_sha` | `string` | yes |  |
| `state` | `"preparing"` | yes |  |

**Variant 2**

Schema: `object`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `commit_sha` | `string` | yes |  |
| `state` | `"published"` | yes |  |

### `AttemptRecoveryProjection`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `block_retry_count` | `integer` (uint64) | yes |  |
| `history_complete` | `boolean` | yes |  |
| `retries` | array<[`ExecutionRetry`](#executionretry)> | yes |  |
| `retry_count` | `integer` (uint64) | yes |  |
| `system_retry_count` | `integer` (uint64) | yes |  |

### `BrowserCreateRunRequestBody`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `idempotency_key` | `string` | yes | Stable key for retries of the same launch intent. Required when creating a run; preview does not create one. |
| `inputs` | `object` | no | Named RuntimeInput values in ProtoJSON form, for example `{"count":{"newValue":{"integerDecimal":"26"}}}`. |
| `launch_transcript_id` | `string` (uuid) | no | Optional exact Agent UUID used as private launch provenance and the default wake target. |
| `name` | `string` \| `null` | no | Optional display name for the run. |
| `run_profile` | `object` \| `null` | no | Omit for the default profile, use null for no profile, or select `{"source":"saved","profile_id":"<uuid>"}` or `{"source":"inline","document":{...}}`. |
| `workflow` | [`RootWorkflowSelector`](#rootworkflowselector) | yes | Select a workflow from an attachment, a published branch, or an exact published commit. |

### `BrowserDeletedExecutionOutputResponse`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `deleted_at` | `string` (date-time) | yes |  |
| `deleted_reason` | `string` \| `null` | no |  |
| `delivery_kind` | `string` | yes |  |
| `id` | `string` | yes |  |
| `name` | `string` \| `null` | no |  |
| `output_name` | `string` | yes |  |
| `size_bytes` | `integer` \| `null` | no |  |

### `BrowserExecutionPlanPreview`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `payload` | any JSON | yes |  |

### `BrowserLaunchRequestBody`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `idempotency_key` | `string` | no | Stable key for retries of the same launch intent. Required when creating a run; preview does not create one. |
| `inputs` | `object` | no | Named RuntimeInput values in ProtoJSON form, for example `{"count":{"newValue":{"integerDecimal":"26"}}}`. |
| `launch_transcript_id` | `string` (uuid) | no | Optional exact Agent UUID used as private launch provenance and the default wake target. |
| `name` | `string` \| `null` | no | Optional display name for the run. |
| `run_profile` | `object` \| `null` | no | Omit for the default profile, use null for no profile, or select `{"source":"saved","profile_id":"<uuid>"}` or `{"source":"inline","document":{...}}`. |
| `workflow` | [`RootWorkflowSelector`](#rootworkflowselector) | yes | Select a workflow from an attachment, a published branch, or an exact published commit. |

### `BrowserPrepareRunRequestBody`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `idempotency_key` | `string` | yes | Stable key for retries of the same launch intent. Required when creating a run; preview does not create one. |
| `inputs` | `object` | no | Named RuntimeInput values in ProtoJSON form, for example `{"count":{"newValue":{"integerDecimal":"26"}}}`. |
| `launch_transcript_id` | `string` (uuid) | no | Optional exact Agent UUID used as private launch provenance and the default wake target. |
| `name` | `string` \| `null` | no | Optional display name for the run. |
| `run_profile` | `object` \| `null` | no | Omit for the default profile, use null for no profile, or select `{"source":"saved","profile_id":"<uuid>"}` or `{"source":"inline","document":{...}}`. |
| `upload_code_bundle` | `boolean` | no | Upload or reuse a code bundle for the exact root repository commit. |
| `workflow` | [`RootWorkflowSelector`](#rootworkflowselector) | yes | Select a workflow from an attachment, a published branch, or an exact published commit. |

### `BrowserRunControlStateResponse`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `completed_at` | `string` \| `null` | no |  |
| `failure` | [`Failure`](#failure) \| `null` | no |  |
| `held_nodes` | any JSON | no |  |
| `is_terminal` | `boolean` | yes |  |
| `lifecycle` | [`RunLifecycleResponse`](#runlifecycleresponse) | yes |  |
| `pause_gate` | any JSON | no |  |
| `pause_input_schema_json` | `string` \| `null` | no |  |
| `pause_review_id` | `string` \| `null` | no |  |
| `run_id` | `string` | yes |  |
| `started_at` | `string` \| `null` | no |  |
| `status` | `string` | yes |  |

### `BrowserRunDetailBaseResponse`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `completed_at` | `string` \| `null` | no |  |
| `created_at` | `string` (date-time) | yes |  |
| `failure` | [`Failure`](#failure) \| `null` | no |  |
| `held_nodes` | any JSON | no |  |
| `id` | `string` | yes |  |
| `is_terminal` | `boolean` | yes |  |
| `lab_id` | `string` | yes |  |
| `launch_session_id` | `string` \| `null` | no |  |
| `launch_source` | [`RunLaunchSource`](#runlaunchsource) | yes |  |
| `lifecycle` | [`RunLifecycleResponse`](#runlifecycleresponse) | yes |  |
| `name` | `string` \| `null` | no |  |
| `node_count` | `integer` \| `null` | no |  |
| `pause_gate` | any JSON | no |  |
| `pause_input_schema_json` | `string` \| `null` | no |  |
| `pause_review_id` | `string` \| `null` | no |  |
| `placement` | [`RunPlacementSummaryResponse`](#runplacementsummaryresponse) \| `null` | no |  |
| `preparation_failed` | `boolean` | yes |  |
| `principal_display_name` | `string` \| `null` | no |  |
| `principal_user_id` | `string` \| `null` | no |  |
| `run_number` | `integer` (int32) | yes |  |
| `run_profile` | any JSON | no |  |
| `run_profile_yaml` | `string` \| `null` | no |  |
| `started_at` | `string` \| `null` | no |  |
| `status` | `string` | yes |  |
| `workflow_key` | `string` | yes |  |

### `BrowserRunDetailResponse`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `attempts` | array<[`BrowserRunNodeProjectionResponse`](#browserrunnodeprojectionresponse)> | yes |  |
| `completed_at` | `string` \| `null` | no |  |
| `created_at` | `string` (date-time) | yes |  |
| `failure` | [`Failure`](#failure) \| `null` | no |  |
| `graph` | any JSON | yes |  |
| `held_nodes` | any JSON | no |  |
| `id` | `string` | yes |  |
| `is_terminal` | `boolean` | yes |  |
| `lab_id` | `string` | yes |  |
| `launch_session_id` | `string` \| `null` | no |  |
| `launch_source` | [`RunLaunchSource`](#runlaunchsource) | yes |  |
| `lifecycle` | [`RunLifecycleResponse`](#runlifecycleresponse) | yes |  |
| `name` | `string` \| `null` | no |  |
| `node_count` | `integer` \| `null` | no |  |
| `pause_gate` | any JSON | no |  |
| `pause_input_schema_json` | `string` \| `null` | no |  |
| `pause_review_id` | `string` \| `null` | no |  |
| `placement` | [`RunPlacementSummaryResponse`](#runplacementsummaryresponse) \| `null` | no |  |
| `preparation_failed` | `boolean` | yes |  |
| `principal_display_name` | `string` \| `null` | no |  |
| `principal_user_id` | `string` \| `null` | no |  |
| `run_number` | `integer` (int32) | yes |  |
| `run_profile` | any JSON | no |  |
| `run_profile_yaml` | `string` \| `null` | no |  |
| `started_at` | `string` \| `null` | no |  |
| `status` | `string` | yes |  |
| `workflow_key` | `string` | yes |  |

### `BrowserRunInspectResponse`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `attempts` | array<[`BrowserRunNodeProjectionResponse`](#browserrunnodeprojectionresponse)> | yes |  |
| `completed_at` | `string` \| `null` | no |  |
| `created_at` | `string` (date-time) | yes |  |
| `effective_policies_yaml` | `string` \| `null` | no |  |
| `execution_attempts` | array<[`BrowserRunNodeStateResponse`](#browserrunnodestateresponse)> | yes |  |
| `execution_plan_id` | `string` \| `null` | no |  |
| `execution_plan_payload` | any JSON | no |  |
| `failure` | [`Failure`](#failure) \| `null` | no |  |
| `graph` | any JSON | yes |  |
| `held_nodes` | any JSON | no |  |
| `id` | `string` | yes |  |
| `is_terminal` | `boolean` | yes |  |
| `lab_id` | `string` | yes |  |
| `launch_session_id` | `string` \| `null` | no |  |
| `launch_source` | [`RunLaunchSource`](#runlaunchsource) | yes |  |
| `lifecycle` | [`RunLifecycleResponse`](#runlifecycleresponse) | yes |  |
| `name` | `string` \| `null` | no |  |
| `node_count` | `integer` \| `null` | no |  |
| `pause_gate` | any JSON | no |  |
| `pause_input_schema_json` | `string` \| `null` | no |  |
| `pause_review_id` | `string` \| `null` | no |  |
| `placement` | [`RunPlacementSummaryResponse`](#runplacementsummaryresponse) \| `null` | no |  |
| `preparation_failed` | `boolean` | yes |  |
| `principal_display_name` | `string` \| `null` | no |  |
| `principal_user_id` | `string` \| `null` | no |  |
| `run_number` | `integer` (int32) | yes |  |
| `run_profile` | any JSON | no |  |
| `run_profile_yaml` | `string` \| `null` | no |  |
| `runtime_child_projections` | `object` | yes |  |
| `source_branch_seed_name` | `string` \| `null` | no |  |
| `started_at` | `string` \| `null` | no |  |
| `status` | `string` | yes |  |
| `workflow_key` | `string` | yes |  |

### `BrowserRunListResponse`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `has_more` | `boolean` | yes |  |
| `next_offset` | `integer` \| `null` | no |  |
| `runs` | array<[`BrowserRunSummaryResponse`](#browserrunsummaryresponse)> | yes |  |
| `total` | `integer` (int64) | yes |  |

### `BrowserRunNodeProjectionResponse`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `attempt_number` | `integer` (uint32) | yes |  |
| `completed_at` | `string` \| `null` | no |  |
| `created_at` | `string` (date-time) | yes |  |
| `deleted_outputs` | `object` \| `null` | no |  |
| `error_message` | `string` \| `null` | no |  |
| `id` | `string` | yes |  |
| `node_id` | `string` | yes |  |
| `parent_node_id` | `string` \| `null` | no |  |
| `recovery` | [`AttemptRecoveryProjection`](#attemptrecoveryprojection) | yes |  |
| `resolution` | `string` | yes |  |
| `source_run_id` | `string` \| `null` | no |  |
| `started_at` | `string` \| `null` | no |  |
| `status` | `string` | yes |  |

### `BrowserRunNodeStateResponse`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `attempt_number` | `integer` (uint32) | yes |  |
| `claimed_connection_generation` | `integer` \| `null` | no |  |
| `completed_at` | `string` \| `null` | no |  |
| `compute_endpoint_backend_id` | `string` \| `null` | no |  |
| `compute_endpoint_id` | `string` \| `null` | no |  |
| `compute_endpoint_name` | `string` \| `null` | no |  |
| `compute_pool_id` | `string` \| `null` | no |  |
| `compute_pool_name` | `string` \| `null` | no |  |
| `created_at` | `string` (date-time) | yes |  |
| `deleted_outputs` | `object` \| `null` | no |  |
| `error_message` | `string` \| `null` | no |  |
| `execution_backend` | `string` \| `null` | no |  |
| `execution_node` | any JSON | no |  |
| `id` | `string` | yes |  |
| `last_placement_failure` | any JSON | no |  |
| `node_id` | `string` | yes |  |
| `parent_node_id` | `string` \| `null` | no |  |
| `placement_failure_count` | `integer` (uint) | yes |  |
| `recovery` | [`AttemptRecoveryProjection`](#attemptrecoveryprojection) | yes |  |
| `resolution` | `string` | yes |  |
| `source_run_id` | `string` \| `null` | no |  |
| `started_at` | `string` \| `null` | no |  |
| `status` | `string` | yes |  |
| `workspace_id` | `string` \| `null` | no |  |

### `BrowserRunPreviewResponse`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `compile_source` | any JSON | yes |  |
| `execution_plan_preview` | [`BrowserExecutionPlanPreview`](#browserexecutionplanpreview) | yes |  |
| `nodes` | array<any JSON> | yes |  |
| `pinning` | any JSON | yes |  |
| `preparation` | any JSON | yes |  |
| `readiness` | [`BrowserRunReadiness`](#browserrunreadiness) | yes |  |
| `warnings` | array<`string`> | yes |  |

### `BrowserRunReadiness`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `issues` | array<any JSON> | yes |  |

### `BrowserRunRuntimeChildNodeResponse`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `attempt_id` | `string` | yes |  |
| `execution_node` | any JSON | yes |  |
| `label` | `string` | yes |  |
| `node_id` | `string` | yes |  |
| `recovery` | [`AttemptRecoveryProjection`](#attemptrecoveryprojection) | yes |  |
| `role` | `string` | yes |  |
| `status` | `string` | yes |  |

### `BrowserRunRuntimeChildProjectionResponse`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `children` | array<[`BrowserRunRuntimeChildNodeResponse`](#browserrunruntimechildnoderesponse)> | yes |  |
| `graph` | any JSON | yes |  |

### `BrowserRunSummaryResponse`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `completed_at` | `string` \| `null` | no |  |
| `created_at` | `string` (date-time) | yes |  |
| `failure` | [`Failure`](#failure) \| `null` | no |  |
| `id` | `string` | yes |  |
| `is_terminal` | `boolean` | yes |  |
| `lab_id` | `string` | yes |  |
| `launch_session_id` | `string` \| `null` | no |  |
| `launch_source` | [`RunLaunchSource`](#runlaunchsource) | yes |  |
| `lifecycle` | [`RunLifecycleResponse`](#runlifecycleresponse) | yes |  |
| `name` | `string` \| `null` | no |  |
| `node_count` | `integer` \| `null` | no |  |
| `preparation_failed` | `boolean` | yes |  |
| `principal_display_name` | `string` \| `null` | no |  |
| `principal_user_id` | `string` \| `null` | no |  |
| `run_number` | `integer` (int32) | yes |  |
| `started_at` | `string` \| `null` | no |  |
| `status` | `string` | yes |  |
| `workflow_key` | `string` | yes |  |

### `DeleteRunResponse`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `deleted_artifacts` | `integer` (uint32) | yes |  |
| `deleted_events` | `integer` (uint32) | yes |  |
| `deleted_execution_attempts` | `integer` (uint32) | yes |  |
| `deleted_gates` | `integer` (uint32) | yes |  |
| `deleted_runs` | `integer` (uint32) | yes |  |

### `ExecutionRetry`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `at` | `string` | yes |  |
| `backend` | `string` \| `null` | yes |  |
| `category` | [`ExecutionRetryCategory`](#executionretrycategory) | yes |  |
| `details` | any JSON | yes |  |
| `number` | `integer` (uint64) | yes |  |
| `reason` | `string` | yes |  |

### `ExecutionRetryCategory`

Schema: `"system"` \| `"block"`

### `FailRunBody`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `error_message` | `string` \| `null` | no |  |

### `Failure`

One small, transport-neutral failure value for external and durable boundaries. `retryable` is a producer-owned fact, not a retry policy.

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `certainty` | [`FailureCertainty`](#failurecertainty) | yes |  |
| `code` | `string` | yes |  |
| `kind` | [`FailureKind`](#failurekind) | yes |  |
| `message` | `string` | yes |  |
| `retryable` | `boolean` | yes |  |

### `FailureCertainty`

Whether Athena knows that a failed mutation did not take effect.

Schema: `"known"` \| `"unknown"`

### `FailureKind`

Stable classification shared by every externally visible Athena failure. Domain errors stay local until their owning application boundary projects them into this contract.

Schema: `"invalid_argument"` \| `"unauthenticated"` \| `"permission_denied"` \| `"not_found"` \| `"conflict"` \| `"failed_precondition"` \| `"resource_exhausted"` \| `"unavailable"` \| `"internal"`

### `KillNodesResponse`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `killed_nodes` | array<`string`> | yes |  |
| `run_id` | `string` (uuid) | yes |  |

### `NodeIdsBody`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `node_ids` | array<`string`> | yes |  |

### `PublishedBranchRootWorkflowSelector`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `branch_name` | `string` | yes |  |
| `repo_url` | `string` | yes |  |
| `workflow_key` | `string` | yes |  |

### `PublishedCommitRootWorkflowSelector`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `commit_sha` | `string` | yes |  |
| `repo_url` | `string` | yes |  |
| `workflow_key` | `string` | yes |  |

### `PublishedRefSelector`

**Variant 1**

Schema: `object`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `branch_name` | `string` | yes |  |
| `kind` | `"branch"` | yes |  |

**Variant 2**

Schema: `object`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `commit_sha` | `string` | yes |  |
| `kind` | `"commit"` | yes |  |

### `ReleaseNodesBody`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `expected_review_ids` | `object` | yes |  |
| `input` | JSON (schema unspecified) | no |  |
| `node_ids` | array<`string`> | yes |  |

### `ResumeRunBody`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `expected_review_id` | `string` | yes |  |
| `input` | JSON (schema unspecified) | no |  |

### `RootWorkflowSelector`

**Variant 1**

Schema: [`AttachmentRootWorkflowSelector`](#attachmentrootworkflowselector)

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `source_id` | `string` | yes |  |
| `workflow_key` | `string` | yes |  |

**Variant 2**

Schema: [`PublishedBranchRootWorkflowSelector`](#publishedbranchrootworkflowselector)

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `branch_name` | `string` | yes |  |
| `repo_url` | `string` | yes |  |
| `workflow_key` | `string` | yes |  |

**Variant 3**

Schema: [`PublishedCommitRootWorkflowSelector`](#publishedcommitrootworkflowselector)

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `commit_sha` | `string` | yes |  |
| `repo_url` | `string` | yes |  |
| `workflow_key` | `string` | yes |  |

### `RunCapabilitiesResponse`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `can_kill` | `boolean` | yes |  |
| `can_pause` | `boolean` | yes |  |
| `can_resume` | `boolean` | yes |  |
| `can_start` | `boolean` | yes |  |

### `RunLaunchSource`

**Variant 1**

Schema: `object`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `commit_sha` | `string` | yes |  |
| `kind` | `"published_ref"` | yes |  |
| `repo_id` | `string` | yes |  |
| `repo_url` | `string` | yes |  |
| `requested_ref` | [`PublishedRefSelector`](#publishedrefselector) | yes |  |

**Variant 2**

Schema: `object`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `attachment_id` | `string` (uuid) | yes |  |
| `authoring_context_id` | `string` (uuid) | yes |  |
| `branch_name` | `string` | yes |  |
| `kind` | `"attachment"` | yes |  |
| `repo_id` | `string` | yes |  |
| `repo_url` | `string` | yes |  |
| `revision` | [`AttachmentSourceRevision`](#attachmentsourcerevision) | yes |  |
| `workspace_id` | `string` (uuid) | yes |  |

### `RunLifecycleResponse`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `blocked_reason` | `string` \| `null` | no |  |
| `capabilities` | [`RunCapabilitiesResponse`](#runcapabilitiesresponse) | yes |  |
| `display_label` | `string` | yes |  |
| `display_status` | `string` | yes |  |
| `display_tone` | `string` | yes |  |
| `is_terminal` | `boolean` | yes |  |
| `run_id` | `string` | yes |  |
| `status` | `string` | yes |  |

### `RunPlacementSummaryResponse`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `compute_endpoint_name` | `string` \| `null` | no |  |
| `compute_pool_name` | `string` \| `null` | no |  |
| `execution_backend` | `string` \| `null` | no |  |
| `mixed` | `boolean` | yes |  |
