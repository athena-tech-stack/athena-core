# Artifacts

<!-- Generated from packages/athena-core-control/catalog/http_api/openapi.json. Do not edit. -->

## Endpoints

| Method | Path | Summary |
| --- | --- | --- |
| `GET` | `/api/v1/artifacts` | List artifacts in a lab |
| `GET` | `/api/v1/artifacts/by-hash/{content_hash}` | Look up an artifact by content hash |
| `POST` | `/api/v1/artifacts/search` | Search artifacts |
| `GET` | `/api/v1/artifacts/{artifact_id}` | Get an artifact by ID |
| `GET` | `/api/v1/artifacts/{artifact_id}/lineage` | Get artifact lineage |

## `GET /api/v1/artifacts`

**List artifacts in a lab**

List artifacts in a lab with optional run, node, MIME type, and sort filters.

#### Parameters

| Name | In | Type | Required | Description |
| --- | --- | --- | --- | --- |
| `lab_id` | `query` | `string` (uuid) | yes |  |
| `limit` | `query` | `integer` (int64) | no |  |
| `mime_type` | `query` | `string` \| `null` | no |  |
| `node_id` | `query` | `string` \| `null` | no |  |
| `offset` | `query` | `integer` (int64) | no |  |
| `run_id` | `query` | `string` \| `null` | no |  |
| `run_ids` | `query` | `string` \| `null` | no |  |
| `sort_by` | `query` | [`ArtifactSortBy`](#artifactsortby) | no |  |
| `sort_order` | `query` | [`ArtifactSortOrder`](#artifactsortorder) | no |  |

#### Responses

- `200` — [`ArtifactListResponse`](#artifactlistresponse)
- `default` — [`ApiErrorEnvelope`](#apierrorenvelope)

#### Example

```bash
curl -X GET "https://buildathena.dev/api/v1/artifacts" \
  -H "Authorization: Bearer $ATHENA_API_KEY"
```

## `GET /api/v1/artifacts/by-hash/{content_hash}`

**Look up an artifact by content hash**

Find the latest artifact in a lab matching an exact content hash.

#### Parameters

| Name | In | Type | Required | Description |
| --- | --- | --- | --- | --- |
| `lab_id` | `query` | `string` (uuid) | yes |  |

#### Responses

- `200` — [`ArtifactResponse`](#artifactresponse)
- `default` — [`ApiErrorEnvelope`](#apierrorenvelope)

#### Example

```bash
curl -X GET "https://buildathena.dev/api/v1/artifacts/by-hash/{content_hash}" \
  -H "Authorization: Bearer $ATHENA_API_KEY"
```

## `POST /api/v1/artifacts/search`

**Search artifacts**

Search lab artifacts by tags, content hash, name pattern, runs, and MIME type.

#### Request Body (`application/json`)

Schema: [`SearchBody`](#searchbody)

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `content_hash` | `string` \| `null` | no |  |
| `lab_id` | `string` (uuid) | yes |  |
| `limit` | `integer` (int64) | no |  |
| `mime_type` | `string` \| `null` | no |  |
| `name_pattern` | `string` \| `null` | no |  |
| `node_id` | `string` \| `null` | no |  |
| `offset` | `integer` (int64) | no |  |
| `run_id` | `string` \| `null` | no |  |
| `run_ids` | `array` \| `null` | no |  |
| `sort_by` | [`ArtifactSortBy`](#artifactsortby) | no |  |
| `sort_order` | [`ArtifactSortOrder`](#artifactsortorder) | no |  |
| `tags` | `array` \| `null` | no |  |

#### Responses

- `200` — [`ArtifactListResponse`](#artifactlistresponse)
- `default` — [`ApiErrorEnvelope`](#apierrorenvelope)

#### Example

```bash
curl -X POST "https://buildathena.dev/api/v1/artifacts/search" \
  -H "Authorization: Bearer $ATHENA_API_KEY" \
  -H "Content-Type: application/json" \
  -d '{
  "content_hash": "string",
  "lab_id": "00000000-0000-0000-0000-000000000000",
  "limit": 100,
  "mime_type": "string",
  "name_pattern": "string",
  "node_id": "string",
  "offset": 0,
  "run_id": "00000000-0000-0000-0000-000000000000",
  "run_ids": [
    "00000000-0000-0000-0000-000000000000"
  ],
  "sort_by": "created_at",
  "sort_order": "asc",
  "tags": [
    "string"
  ]
}'
```

## `GET /api/v1/artifacts/{artifact_id}`

**Get an artifact by ID**

Retrieve metadata and access capabilities for a single artifact.

#### Responses

- `200` — [`ArtifactResponse`](#artifactresponse)
- `default` — [`ApiErrorEnvelope`](#apierrorenvelope)

#### Example

```bash
curl -X GET "https://buildathena.dev/api/v1/artifacts/{artifact_id}" \
  -H "Authorization: Bearer $ATHENA_API_KEY"
```

## `GET /api/v1/artifacts/{artifact_id}/lineage`

**Get artifact lineage**

Traverse upstream input and downstream output lineage for an artifact.

#### Responses

- `200` — [`ArtifactLineageResponse`](#artifactlineageresponse)
- `default` — [`ApiErrorEnvelope`](#apierrorenvelope)

#### Example

```bash
curl -X GET "https://buildathena.dev/api/v1/artifacts/{artifact_id}/lineage" \
  -H "Authorization: Bearer $ATHENA_API_KEY"
```

## Schemas

### `ApiErrorEnvelope`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `code` | `string` | yes | Machine-readable failure classification (e.g. `invalid_argument`, `unauthenticated`, `permission_denied`, `not_found`). |
| `detail` | `string` | yes | Human-readable error message. |
| `retryable` | `boolean` | yes | Whether retrying the request may succeed. |

### `ArtifactLineageAvailabilityResponse`

Schema: `"available"` \| `"no_producer"` \| `"producer_history_deleted"`

### `ArtifactLineageNodeResponse`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `created_at` | `string` | yes |  |
| `id` | `string` (uuid) | yes |  |
| `name` | `string` | yes |  |
| `node_id` | `string` \| `null` | no |  |
| `run_id` | `string` \| `null` | no |  |

### `ArtifactLineageResponse`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `artifact_id` | `string` (uuid) | yes |  |
| `artifact_name` | `string` | yes |  |
| `availability` | [`ArtifactLineageAvailabilityResponse`](#artifactlineageavailabilityresponse) | yes |  |
| `inputs` | array<[`ArtifactLineageNodeResponse`](#artifactlineagenoderesponse)> | yes |  |
| `outputs` | array<[`ArtifactLineageNodeResponse`](#artifactlineagenoderesponse)> | yes |  |

### `ArtifactListResponse`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `artifacts` | array<[`ArtifactResponse`](#artifactresponse)> | yes |  |
| `has_more` | `boolean` | yes |  |
| `total` | `integer` (int64) | yes |  |

### `ArtifactProducerAttemptResponse`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `id` | `string` (uuid) | yes |  |
| `number` | `integer` \| `null` | no |  |
| `status` | `string` \| `null` | no |  |

### `ArtifactResponse`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `code_sha` | `string` \| `null` | no |  |
| `content_hash` | `string` \| `null` | no |  |
| `created_at` | `string` | yes |  |
| `created_by` | `string` \| `null` | no |  |
| `data_access_kind` | `string` | yes |  |
| `data_access_reason` | `string` | yes |  |
| `external_uri` | `string` \| `null` | no |  |
| `format` | `string` \| `null` | no |  |
| `id` | `string` (uuid) | yes |  |
| `lab_id` | `string` (uuid) | yes |  |
| `metadata` | any JSON | yes |  |
| `mime_type` | `string` \| `null` | no |  |
| `name` | `string` | yes |  |
| `node_id` | `string` \| `null` | no |  |
| `output_node_id` | `string` \| `null` | no |  |
| `params_hash` | `string` \| `null` | no |  |
| `producer_attempt` | [`ArtifactProducerAttemptResponse`](#artifactproducerattemptresponse) \| `null` | no |  |
| `provider_connection_id` | `string` \| `null` | no |  |
| `provider_connection_name` | `string` \| `null` | no |  |
| `reuse` | [`ArtifactReuseResponse`](#artifactreuseresponse) \| `null` | no |  |
| `run_id` | `string` \| `null` | no |  |
| `size_bytes` | `integer` \| `null` | no |  |
| `source_kind` | `string` | yes |  |
| `source_state` | `string` | yes |  |
| `tags` | array<`string`> | yes |  |

### `ArtifactReuseResponse`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `kind` | `string` | yes |  |
| `source_artifact_id` | `string` \| `null` | no |  |
| `source_run_id` | `string` \| `null` | no |  |

### `ArtifactSortBy`

Schema: `"created_at"` \| `"size_bytes"` \| `"name"`

### `ArtifactSortOrder`

Schema: `"asc"` \| `"desc"`

### `SearchBody`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `content_hash` | `string` \| `null` | no |  |
| `lab_id` | `string` (uuid) | yes |  |
| `limit` | `integer` (int64) | no |  |
| `mime_type` | `string` \| `null` | no |  |
| `name_pattern` | `string` \| `null` | no |  |
| `node_id` | `string` \| `null` | no |  |
| `offset` | `integer` (int64) | no |  |
| `run_id` | `string` \| `null` | no |  |
| `run_ids` | `array` \| `null` | no |  |
| `sort_by` | [`ArtifactSortBy`](#artifactsortby) | no |  |
| `sort_order` | [`ArtifactSortOrder`](#artifactsortorder) | no |  |
| `tags` | `array` \| `null` | no |  |
