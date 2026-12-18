# Compute

<!-- Generated from packages/athena-core-control/catalog/http_api/openapi.json. Do not edit. -->

## Endpoints

| Method | Path | Summary |
| --- | --- | --- |
| `GET` | `/api/v1/labs/{lab_id}/compute-summary` | Get lab compute summary |

## `GET /api/v1/labs/{lab_id}/compute-summary`

**Get lab compute summary**

Retrieve live compute endpoints, pools, backend capacity, and queued attempts for a lab.

#### Responses

- `200` — [`ComputeSummaryBrowserPayload`](#computesummarybrowserpayload)
- `default` — [`ApiErrorEnvelope`](#apierrorenvelope)

#### Example

```bash
curl -X GET "https://buildathena.dev/api/v1/labs/{lab_id}/compute-summary" \
  -H "Authorization: Bearer $ATHENA_API_KEY"
```

## Schemas

### `ApiErrorEnvelope`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `code` | `string` | yes | Machine-readable failure classification (e.g. `invalid_argument`, `unauthenticated`, `permission_denied`, `not_found`). |
| `detail` | `string` | yes | Human-readable error message. |
| `retryable` | `boolean` | yes | Whether retrying the request may succeed. |

### `ComputeBackendSummary`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `active_count` | `integer` (uint32) | yes |  |
| `backend` | [`ExecutionBackend`](#executionbackend) | yes |  |
| `capabilities` | any JSON | no |  |
| `id` | `string` (uuid) | yes |  |
| `limit` | `integer` \| `null` | no |  |
| `running_attempts` | array<any JSON> | yes |  |
| `status` | `string` | yes |  |

### `ComputeEndpointSummary`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `active_count` | `integer` (uint32) | yes |  |
| `backends` | array<[`ComputeBackendSummary`](#computebackendsummary)> | yes |  |
| `claim_budget` | `integer` \| `null` | no |  |
| `compute_identity_id` | `string` \| `null` | no |  |
| `compute_identity_name` | `string` \| `null` | no |  |
| `connection_generation` | `integer` (int64) | yes |  |
| `created_at` | `string` \| `null` | no |  |
| `enrolled_by_user_id` | `string` \| `null` | no |  |
| `id` | `string` (uuid) | yes |  |
| `kind` | `string` | yes |  |
| `lab_id` | `string` (uuid) | yes |  |
| `last_heartbeat_at` | `string` \| `null` | no |  |
| `limit` | `integer` \| `null` | no |  |
| `name` | `string` | yes |  |
| `pool_id` | `string` (uuid) | yes |  |
| `running_attempts` | array<any JSON> | yes |  |
| `status` | `string` | yes |  |

### `ComputeOfflineEndpoint`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `last_seen_at` | `string` \| `null` | no |  |
| `name` | `string` | yes |  |

### `ComputePoolRef`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `name` | `string` | no |  |
| `scope` | [`ComputePoolScope`](#computepoolscope) | no |  |

### `ComputePoolScope`

Schema: `"COMPUTE_POOL_SCOPE_UNSPECIFIED"` \| `"COMPUTE_POOL_SCOPE_PERSONAL"` \| `"COMPUTE_POOL_SCOPE_LAB"`

### `ComputePoolSlots`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `active_count` | `integer` (uint32) | yes |  |
| `claim_budget` | `integer` \| `null` | no |  |
| `limit` | `integer` \| `null` | no |  |

### `ComputePoolSummary`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `connected_authoring_daemon_count` | `integer` (uint32) | yes |  |
| `endpoints` | array<[`ComputeEndpointSummary`](#computeendpointsummary)> | yes |  |
| `id` | `string` (uuid) | yes |  |
| `name` | `string` | yes |  |
| `owner_user_id` | `string` \| `null` | no |  |
| `scope` | `string` | yes |  |
| `slots` | [`ComputePoolSlots`](#computepoolslots) | yes |  |
| `status` | `string` | yes |  |
| `waiting_count` | `integer` (uint32) | yes |  |

### `ComputeSummaryBrowserPayload`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `freshness` | [`ComputeSummaryFreshness`](#computesummaryfreshness) | yes |  |
| `pools` | array<[`ComputePoolSummary`](#computepoolsummary)> | yes |  |
| `waiting_runs` | array<[`ComputeWaitingRun`](#computewaitingrun)> | yes |  |
| `waiting_runs_total` | `integer` (uint32) | yes |  |
| `waiting_runs_truncated` | `boolean` | yes |  |

### `ComputeSummaryFreshness`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `computed_at` | `string` | yes |  |
| `live_threshold_seconds` | `integer` (int64) | yes |  |
| `offline_retention_seconds` | `integer` (int64) | yes |  |

### `ComputeWaitingRun`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `diagnosis` | `string` | yes |  |
| `enqueued_at` | `string` \| `null` | no |  |
| `node_id` | `string` | yes |  |
| `offline_endpoint` | [`ComputeOfflineEndpoint`](#computeofflineendpoint) \| `null` | no |  |
| `pool_id` | `string` (uuid) | yes |  |
| `pool_ref` | [`ComputePoolRef`](#computepoolref) | yes |  |
| `queue_position` | `integer` \| `null` | no |  |
| `run_id` | `string` (uuid) | yes |  |
| `run_name` | `string` \| `null` | no |  |
| `run_number` | `integer` (int64) | yes |  |
| `unmet_backend` | [`ExecutionBackend`](#executionbackend) \| `null` | no |  |
| `wanted_backends` | array<[`ExecutionBackend`](#executionbackend)> | yes |  |

### `ExecutionBackend`

Schema: `"process"` \| `"docker"` \| `"kubernetes"`
