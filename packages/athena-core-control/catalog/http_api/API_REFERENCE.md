# Athena HTTP API Reference

<!-- Generated from packages/athena-core-control/catalog/http_api/openapi.json. Do not edit. -->

Programmatic HTTP/JSON API for Athena. Authenticate with a Team API key (`ath_team_...`) or Lab API key (`ath_lab_...`) using the `Authorization: Bearer <key>` header.

## Base URL & OpenAPI Schema

| Setting | Value |
| --- | --- |
| **Hosted base URL** | `https://buildathena.dev` |
| **Self-hosted Core** | Your configured server URL (for example `http://localhost:8000`) |
| **Live OpenAPI 3.1 schema** | `GET /openapi.json` on your Athena server |
| **API version** | `0.9.3` |

## Authentication

Pass a Team API key (`ath_team_...`) or Lab API key (`ath_lab_...`) in the `Authorization` header:

```bash
export ATHENA_API_KEY="ath_lab_..."
curl -H "Authorization: Bearer $ATHENA_API_KEY" "https://buildathena.dev/api/v1/whoami"
```

## Endpoints

| Group | Method | Path | Summary |
| --- | --- | --- | --- |
| Artifacts | `GET` | `/api/v1/artifacts` | List artifacts in a lab |
| Artifacts | `GET` | `/api/v1/artifacts/by-hash/{content_hash}` | Look up an artifact by content hash |
| Artifacts | `POST` | `/api/v1/artifacts/search` | Search artifacts |
| Artifacts | `GET` | `/api/v1/artifacts/{artifact_id}` | Get an artifact by ID |
| Artifacts | `GET` | `/api/v1/artifacts/{artifact_id}/lineage` | Get artifact lineage |
| Compute | `GET` | `/api/v1/labs/{lab_id}/compute-summary` | Get lab compute summary |
| Credentials | `GET` | `/api/v1/labs/{lab_id}/audit-log` | List lab credential audit log |
| Credentials | `GET` | `/api/v1/labs/{lab_id}/credentials` | List lab credentials |
| Credentials | `POST` | `/api/v1/labs/{lab_id}/credentials/providers` | Create a lab provider credential |
| Credentials | `POST` | `/api/v1/labs/{lab_id}/credentials/secrets` | Create a lab secret |
| Credentials | `GET` | `/api/v1/labs/{lab_id}/credentials/{credential_id}` | Get a lab credential |
| Credentials | `PATCH` | `/api/v1/labs/{lab_id}/credentials/{credential_id}` | Update a lab credential |
| Credentials | `DELETE` | `/api/v1/labs/{lab_id}/credentials/{credential_id}` | Delete a lab credential |
| Events | `GET` | `/api/v1/events/progress/latest` | Get latest progress events for a run |
| Events | `POST` | `/api/v1/metrics/points` | Read metric data points |
| Events | `POST` | `/api/v1/metrics/series` | List metric series across runs |
| Gates | `GET` | `/api/v1/runs/{run_id}/overlay` | Get run overlay and gates |
| Gates | `GET` | `/api/v1/runs/{run_id}/overlay/gates` | List gates on a run |
| Gates | `POST` | `/api/v1/runs/{run_id}/overlay/gates` | Create a gate on a run |
| Gates | `GET` | `/api/v1/runs/{run_id}/overlay/gates/{gate_id}` | Get a run gate |
| Gates | `DELETE` | `/api/v1/runs/{run_id}/overlay/gates/{gate_id}` | Retire a run gate |
| Gates | `PUT` | `/api/v1/runs/{run_id}/overlay/gates/{gate_id}/budget` | Update a gate firing budget |
| Gates | `GET` | `/api/v1/runs/{run_id}/overlay/gates/{gate_id}/firings` | List gate firing history |
| Gates | `GET` | `/api/v1/runs/{run_id}/overlay/gates/{gate_id}/inspect` | Inspect a run gate |
| Identity | `GET` | `/api/v1/whoami` | Inspect the authenticated caller |
| Labs | `GET` | `/api/v1/labs` | List visible labs |
| Labs | `POST` | `/api/v1/labs` | Create a lab |
| Labs | `GET` | `/api/v1/labs/{lab_id}` | Get a lab by ID |
| Labs | `PATCH` | `/api/v1/labs/{lab_id}` | Update a lab |
| Labs | `DELETE` | `/api/v1/labs/{lab_id}` | Delete a lab |
| Labs | `GET` | `/api/v1/teams/{team_id}/labs` | List labs in a team |
| Labs | `POST` | `/api/v1/teams/{team_id}/labs` | Create a lab in a specific team |
| Models | `GET` | `/api/v1/labs/{lab_id}/model-routes` | List available model routes for a lab |
| Models | `GET` | `/api/v1/teams/{team_id}/inference-connections` | List team inference connections |
| Models | `POST` | `/api/v1/teams/{team_id}/inference-connections` | Create a team inference connection |
| Models | `DELETE` | `/api/v1/teams/{team_id}/inference-connections/{connection_id}` | Disable a team inference connection |
| Models | `PUT` | `/api/v1/teams/{team_id}/inference-connections/{connection_id}/routes` | Update routes on a team inference connection |
| Models | `GET` | `/api/v1/teams/{team_id}/models` | List models in a team catalog |
| Models | `POST` | `/api/v1/teams/{team_id}/models` | Create a custom team model |
| Models | `PATCH` | `/api/v1/teams/{team_id}/models/{model_id}` | Update a custom team model |
| Models | `DELETE` | `/api/v1/teams/{team_id}/models/{model_id}` | Disable a custom team model |
| Notes | `POST` | `/api/v1/labs/{lab_id}/notes/delete` | Delete a lab note |
| Notes | `POST` | `/api/v1/labs/{lab_id}/notes/get` | Get a lab note |
| Notes | `POST` | `/api/v1/labs/{lab_id}/notes/graph` | Query the lab note reference graph |
| Notes | `POST` | `/api/v1/labs/{lab_id}/notes/history` | List note revision history |
| Notes | `POST` | `/api/v1/labs/{lab_id}/notes/list` | List lab notes |
| Notes | `GET` | `/api/v1/labs/{lab_id}/notes/memory-access` | Get agent memory access setting |
| Notes | `PUT` | `/api/v1/labs/{lab_id}/notes/memory-access` | Update agent memory access setting |
| Notes | `GET` | `/api/v1/labs/{lab_id}/notes/namespaces` | List note namespaces in a lab |
| Notes | `POST` | `/api/v1/labs/{lab_id}/notes/save` | Create or update a lab note |
| Runs | `GET` | `/api/v1/labs/{lab_id}/runs` | List runs in a lab |
| Runs | `POST` | `/api/v1/labs/{lab_id}/runs` | Create a run |
| Runs | `POST` | `/api/v1/labs/{lab_id}/runs/prepare-and-start` | Prepare and start a run |
| Runs | `POST` | `/api/v1/labs/{lab_id}/runs/preview` | Preview a run launch |
| Runs | `GET` | `/api/v1/runs/{run_id}` | Get a run by ID |
| Runs | `DELETE` | `/api/v1/runs/{run_id}` | Delete a run |
| Runs | `POST` | `/api/v1/runs/{run_id}/fail` | Mark a run as failed |
| Runs | `GET` | `/api/v1/runs/{run_id}/inspect` | Inspect a run in detail |
| Runs | `POST` | `/api/v1/runs/{run_id}/kill-nodes` | Kill active nodes in a run |
| Runs | `POST` | `/api/v1/runs/{run_id}/pause` | Pause a running workflow |
| Runs | `POST` | `/api/v1/runs/{run_id}/release-nodes` | Release gated or held nodes in a run |
| Runs | `POST` | `/api/v1/runs/{run_id}/resume` | Resume a paused run |
| Runs | `POST` | `/api/v1/runs/{run_id}/start` | Start a created run |
| Sessions | `GET` | `/api/v1/labs/{lab_id}/sessions` | List sessions in a lab |
| Sessions | `GET` | `/api/v1/labs/{lab_id}/sessions/{session_id}` | Get a session by ID |
| Sessions | `GET` | `/api/v1/labs/{lab_id}/sessions/{session_id}/agents` | List agents in a session |
| Sessions | `GET` | `/api/v1/labs/{lab_id}/sessions/{session_id}/agents/{agent_id}` | Get an agent in a session |
| Workspaces | `GET` | `/api/v1/workspaces` | List workspaces in a lab |
| Workspaces | `GET` | `/api/v1/workspaces/{workspace_id}` | Get a workspace by ID |
| Workspaces | `GET` | `/api/v1/workspaces/{workspace_id}/status` | Get live workspace status |

## Artifacts

### `GET /api/v1/artifacts`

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

### `GET /api/v1/artifacts/by-hash/{content_hash}`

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

### `POST /api/v1/artifacts/search`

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

### `GET /api/v1/artifacts/{artifact_id}`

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

### `GET /api/v1/artifacts/{artifact_id}/lineage`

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

## Compute

### `GET /api/v1/labs/{lab_id}/compute-summary`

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

## Credentials

### `GET /api/v1/labs/{lab_id}/audit-log`

**List lab credential audit log**

List credential audit entries recorded for a lab.

#### Parameters

| Name | In | Type | Required | Description |
| --- | --- | --- | --- | --- |
| `action` | `query` | `string` \| `null` | no |  |
| `limit` | `query` | `integer` (int64) | no |  |
| `offset` | `query` | `integer` (int64) | no |  |
| `resource_type` | `query` | `string` \| `null` | no |  |

#### Responses

- `200` — [`AuditLogResponse`](#auditlogresponse)
- `default` — [`ApiErrorEnvelope`](#apierrorenvelope)

#### Example

```bash
curl -X GET "https://buildathena.dev/api/v1/labs/{lab_id}/audit-log" \
  -H "Authorization: Bearer $ATHENA_API_KEY"
```

### `GET /api/v1/labs/{lab_id}/credentials`

**List lab credentials**

List secret and provider credential metadata configured in a lab.

#### Parameters

| Name | In | Type | Required | Description |
| --- | --- | --- | --- | --- |
| `active_only` | `query` | `boolean` | no |  |
| `credential_type` | `query` | `string` \| `null` | no |  |
| `provider_type` | `query` | `string` \| `null` | no |  |

#### Responses

- `200` — [`CredentialList`](#credentiallist)
- `default` — [`ApiErrorEnvelope`](#apierrorenvelope)

#### Example

```bash
curl -X GET "https://buildathena.dev/api/v1/labs/{lab_id}/credentials" \
  -H "Authorization: Bearer $ATHENA_API_KEY"
```

### `POST /api/v1/labs/{lab_id}/credentials/providers`

**Create a lab provider credential**

Store a new encrypted external provider credential in a lab.

#### Request Body (`application/json`)

Schema: [`CreateProviderBody`](#createproviderbody)

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `config` | `object` | no |  |
| `description` | `string` \| `null` | no |  |
| `name` | `string` | yes |  |
| `provider_type` | `string` | yes |  |
| `value` | `string` \| `null` | no |  |

#### Responses

- `201` — [`CredentialJson`](#credentialjson)
- `default` — [`ApiErrorEnvelope`](#apierrorenvelope)

#### Example

```bash
curl -X POST "https://buildathena.dev/api/v1/labs/{lab_id}/credentials/providers" \
  -H "Authorization: Bearer $ATHENA_API_KEY" \
  -H "Content-Type: application/json" \
  -d '{
  "config": {},
  "description": "string",
  "name": "string",
  "provider_type": "string",
  "value": "string"
}'
```

### `POST /api/v1/labs/{lab_id}/credentials/secrets`

**Create a lab secret**

Store a new encrypted secret credential in a lab.

#### Request Body (`application/json`)

Schema: [`CreateSecretBody`](#createsecretbody)

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `description` | `string` \| `null` | no |  |
| `name` | `string` | yes |  |
| `value` | `string` | yes |  |

#### Responses

- `201` — [`CredentialJson`](#credentialjson)
- `default` — [`ApiErrorEnvelope`](#apierrorenvelope)

#### Example

```bash
curl -X POST "https://buildathena.dev/api/v1/labs/{lab_id}/credentials/secrets" \
  -H "Authorization: Bearer $ATHENA_API_KEY" \
  -H "Content-Type: application/json" \
  -d '{
  "description": "string",
  "name": "string",
  "value": "string"
}'
```

### `GET /api/v1/labs/{lab_id}/credentials/{credential_id}`

**Get a lab credential**

Retrieve metadata for one credential in a lab.

#### Responses

- `200` — [`CredentialJson`](#credentialjson)
- `default` — [`ApiErrorEnvelope`](#apierrorenvelope)

#### Example

```bash
curl -X GET "https://buildathena.dev/api/v1/labs/{lab_id}/credentials/{credential_id}" \
  -H "Authorization: Bearer $ATHENA_API_KEY"
```

### `PATCH /api/v1/labs/{lab_id}/credentials/{credential_id}`

**Update a lab credential**

Update metadata, active status, or rotate the secret value for a lab credential.

#### Request Body (`application/json`)

Schema: [`CredentialPatch`](#credentialpatch)

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `config` | `object` \| `null` | no |  |
| `description` | `string` \| `null` | no |  |
| `is_active` | `boolean` \| `null` | no |  |
| `name` | `string` \| `null` | no |  |
| `value` | `string` \| `null` | no |  |

#### Responses

- `200` — [`CredentialJson`](#credentialjson)
- `default` — [`ApiErrorEnvelope`](#apierrorenvelope)

#### Example

```bash
curl -X PATCH "https://buildathena.dev/api/v1/labs/{lab_id}/credentials/{credential_id}" \
  -H "Authorization: Bearer $ATHENA_API_KEY" \
  -H "Content-Type: application/json" \
  -d '{
  "config": null,
  "description": null,
  "is_active": null,
  "name": null,
  "value": null
}'
```

### `DELETE /api/v1/labs/{lab_id}/credentials/{credential_id}`

**Delete a lab credential**

Delete a credential from a lab.

#### Responses

- `204`: no content
- `default` — [`ApiErrorEnvelope`](#apierrorenvelope)

#### Example

```bash
curl -X DELETE "https://buildathena.dev/api/v1/labs/{lab_id}/credentials/{credential_id}" \
  -H "Authorization: Bearer $ATHENA_API_KEY"
```

## Events

### `GET /api/v1/events/progress/latest`

**Get latest progress events for a run**

Retrieve the latest per-node progress snapshot for a run.

#### Parameters

| Name | In | Type | Required | Description |
| --- | --- | --- | --- | --- |
| `run_id` | `query` | `string` | yes |  |

#### Responses

- `200` — [`LatestProgressResponse`](#latestprogressresponse)
- `default` — [`ApiErrorEnvelope`](#apierrorenvelope)

#### Example

```bash
curl -X GET "https://buildathena.dev/api/v1/events/progress/latest" \
  -H "Authorization: Bearer $ATHENA_API_KEY"
```

### `POST /api/v1/metrics/points`

**Read metric data points**

Read paginated scalar metric points for a selected run/node/metric series.

#### Request Body (`application/json`)

Schema: [`ReadMetricPointsRequest`](#readmetricpointsrequest)

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `mode` | [`MetricPointReadMode`](#metricpointreadmode) | yes |  |
| `series` | [`MetricSeriesRequestKey`](#metricseriesrequestkey) | yes |  |

#### Responses

- `200` — [`MetricPointPage`](#metricpointpage)
- `default` — [`ApiErrorEnvelope`](#apierrorenvelope)

#### Example

```bash
curl -X POST "https://buildathena.dev/api/v1/metrics/points" \
  -H "Authorization: Bearer $ATHENA_API_KEY" \
  -H "Content-Type: application/json" \
  -d '{
  "mode": {
    "kind": "sampled",
    "max_points": 0
  },
  "series": {
    "name": "string",
    "node_id": "string",
    "run_id": "string"
  }
}'
```

### `POST /api/v1/metrics/series`

**List metric series across runs**

Discover available scalar metric series across one or more runs.

#### Request Body (`application/json`)

Schema: [`ListMetricSeriesRequest`](#listmetricseriesrequest)

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `cursor` | `string` \| `null` | no |  |
| `limit` | `integer` \| `null` | no |  |
| `metric_names` | `array` \| `null` | no |  |
| `node_id` | `string` \| `null` | no |  |
| `run_ids` | array<`string`> | no |  |
| `target` | [`NodeTarget`](#nodetarget) \| `null` | no |  |

#### Responses

- `200` — [`MetricSeriesListResult`](#metricserieslistresult)
- `default` — [`ApiErrorEnvelope`](#apierrorenvelope)

#### Example

```bash
curl -X POST "https://buildathena.dev/api/v1/metrics/series" \
  -H "Authorization: Bearer $ATHENA_API_KEY" \
  -H "Content-Type: application/json" \
  -d '{
  "cursor": "string",
  "limit": 0,
  "metric_names": [
    "string"
  ],
  "node_id": "string",
  "run_ids": [],
  "target": null
}'
```

## Gates

### `GET /api/v1/runs/{run_id}/overlay`

**Get run overlay and gates**

Retrieve the active overlay state and all gates attached to a run.

#### Responses

- `200` — [`RunOverlay`](#runoverlay)
- `default` — [`ApiErrorEnvelope`](#apierrorenvelope)

#### Example

```bash
curl -X GET "https://buildathena.dev/api/v1/runs/{run_id}/overlay" \
  -H "Authorization: Bearer $ATHENA_API_KEY"
```

### `GET /api/v1/runs/{run_id}/overlay/gates`

**List gates on a run**

List all or active-only gates attached to a run.

#### Parameters

| Name | In | Type | Required | Description |
| --- | --- | --- | --- | --- |
| `active_only` | `query` | `boolean` | no |  |

#### Responses

- `200` — [`GateList`](#gatelist)
- `default` — [`ApiErrorEnvelope`](#apierrorenvelope)

#### Example

```bash
curl -X GET "https://buildathena.dev/api/v1/runs/{run_id}/overlay/gates" \
  -H "Authorization: Bearer $ATHENA_API_KEY"
```

### `POST /api/v1/runs/{run_id}/overlay/gates`

**Create a gate on a run**

Attach an idempotent metric or event gate policy to a run.

#### Request Body (`application/json`)

Schema: [`CreateGateRequest`](#creategaterequest)

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `actions` | array<[`GateAction`](#gateaction)> | no |  |
| `budget` | [`GateBudget`](#gatebudget) | no |  |
| `description` | `string` | no |  |
| `idempotency_key` | `string` | yes |  |
| `inputSchemaJson` | `string` | no |  |
| `name` | `string` | no |  |
| `predicate` | [`GatePredicate`](#gatepredicate) | no |  |

#### Responses

- `201` — [`Gate`](#gate)
- `default` — [`ApiErrorEnvelope`](#apierrorenvelope)

#### Example

```bash
curl -X POST "https://buildathena.dev/api/v1/runs/{run_id}/overlay/gates" \
  -H "Authorization: Bearer $ATHENA_API_KEY" \
  -H "Content-Type: application/json" \
  -d '{
  "actions": [
    {
      "hold": {
        "block": {
          "blockKey": {},
          "repoUrl": {}
        },
        "node": "string",
        "runs": {
          "runIds": {}
        }
      },
      "kill": {
        "block": {
          "blockKey": {},
          "repoUrl": {}
        },
        "node": "string",
        "run": {},
        "runs": {
          "runIds": {}
        }
      },
      "pause": {
        "runs": {
          "runIds": {}
        }
      },
      "resume": {
        "runs": {
          "runIds": {}
        }
      },
      "start": {
        "runs": {
          "runIds": {}
        }
      },
      "wake": {
        "agentId": "string",
        "agentMode": "WAKE_AGENT_MODE_UNSPECIFIED",
        "approvalMode": "AGENT_APPROVAL_MODE_UNSPECIFIED",
        "authority": {
          "builtInRole": {},
          "customRoleId": {},
          "owner": {}
        },
        "context": "string",
        "memoryNamespaces": {
          "names": {}
        },
        "modelSelector": {
          "connectionName": {},
          "modelKey": {}
        }
      },
      "webhook": {
        "secretRef": "string",
        "url": "string"
      }
    }
  ],
  "budget": {
    "remaining": "string",
    "unlimited": {}
  },
  "description": "string",
  "idempotency_key": "string",
  "inputSchemaJson": "string",
  "name": "string",
  "predicate": {
    "attemptStatus": {
      "any": {},
      "block": {
        "blockKey": "string",
        "repoUrl": "string"
      },
      "node": "string",
      "status": "ATTEMPT_STATUS_UNSPECIFIED"
    },
    "compound": {
      "operator": "COMPOUND_OPERATOR_UNSPECIFIED",
      "predicates": [
        {
          "attemptStatus": {},
          "compound": {},
          "gateReference": {},
          "metricThreshold": {},
          "metricWindow": {},
          "not": {},
          "runStatus": {}
        }
      ]
    },
    "gateReference": {
      "gateId": "string"
    },
    "metricThreshold": {
      "block": {
        "blockKey": "string",
        "repoUrl": "string"
      },
      "metricName": "string",
      "node": "string",
      "operator": "METRIC_COMPARISON_OPERATOR_UNSPECIFIED",
      "threshold": 0.0
    },
    "metricWindow": {
      "block": {
        "blockKey": "string",
        "repoUrl": "string"
      },
      "metricName": "string",
      "node": "string",
      "operator": "METRIC_COMPARISON_OPERATOR_UNSPECIFIED",
      "reducer": "METRIC_REDUCER_UNSPECIFIED",
      "threshold": 0.0,
      "window": 0
    },
    "not": {
      "predicate": {
        "attemptStatus": {
          "any": {},
          "block": {},
          "node": {},
          "status": {}
        },
        "compound": {
          "operator": {},
          "predicates": {}
        },
        "gateReference": {
          "gateId": {}
        },
        "metricThreshold": {
          "block": {},
          "metricName": {},
          "node": {},
          "operator": {},
          "threshold": {}
        },
        "metricWindow": {
          "block": {},
          "metricName": {},
          "node": {},
          "operator": {},
          "reducer": {},
          "threshold": {},
          "window": {}
        },
        "not": {
          "predicate": {}
        },
        "runStatus": {
          "any": {},
          "status": {}
        }
      }
    },
    "runStatus": {
      "any": {},
      "status": "RUN_STATUS_UNSPECIFIED"
    }
  }
}'
```

### `GET /api/v1/runs/{run_id}/overlay/gates/{gate_id}`

**Get a run gate**

Retrieve a single gate attached to a run.

#### Responses

- `200` — [`Gate`](#gate)
- `default` — [`ApiErrorEnvelope`](#apierrorenvelope)

#### Example

```bash
curl -X GET "https://buildathena.dev/api/v1/runs/{run_id}/overlay/gates/{gate_id}" \
  -H "Authorization: Bearer $ATHENA_API_KEY"
```

### `DELETE /api/v1/runs/{run_id}/overlay/gates/{gate_id}`

**Retire a run gate**

Idempotently retire an active gate on a run.

#### Request Body (`application/json`)

Schema: [`RetireGateRequest`](#retiregaterequest)

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `idempotency_key` | `string` | yes |  |

#### Responses

- `204`: no content
- `default` — [`ApiErrorEnvelope`](#apierrorenvelope)

#### Example

```bash
curl -X DELETE "https://buildathena.dev/api/v1/runs/{run_id}/overlay/gates/{gate_id}" \
  -H "Authorization: Bearer $ATHENA_API_KEY" \
  -H "Content-Type: application/json" \
  -d '{
  "idempotency_key": "string"
}'
```

### `PUT /api/v1/runs/{run_id}/overlay/gates/{gate_id}/budget`

**Update a gate firing budget**

Update the remaining firing budget on an active run gate.

#### Request Body (`application/json`)

Schema: [`SetGateBudgetRequest`](#setgatebudgetrequest)

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `budget` | [`GateBudget`](#gatebudget) | yes |  |
| `idempotency_key` | `string` | yes |  |

#### Responses

- `200` — [`Gate`](#gate)
- `default` — [`ApiErrorEnvelope`](#apierrorenvelope)

#### Example

```bash
curl -X PUT "https://buildathena.dev/api/v1/runs/{run_id}/overlay/gates/{gate_id}/budget" \
  -H "Authorization: Bearer $ATHENA_API_KEY" \
  -H "Content-Type: application/json" \
  -d '{
  "budget": {
    "remaining": "string",
    "unlimited": {}
  },
  "idempotency_key": "string"
}'
```

### `GET /api/v1/runs/{run_id}/overlay/gates/{gate_id}/firings`

**List gate firing history**

Retrieve paginated firing records for a gate on a run.

#### Parameters

| Name | In | Type | Required | Description |
| --- | --- | --- | --- | --- |
| `before_sequence` | `query` | `integer` \| `null` | no |  |
| `limit` | `query` | `integer` \| `null` | no |  |

#### Responses

- `200` — [`GateFiringList`](#gatefiringlist)
- `default` — [`ApiErrorEnvelope`](#apierrorenvelope)

#### Example

```bash
curl -X GET "https://buildathena.dev/api/v1/runs/{run_id}/overlay/gates/{gate_id}/firings" \
  -H "Authorization: Bearer $ATHENA_API_KEY"
```

### `GET /api/v1/runs/{run_id}/overlay/gates/{gate_id}/inspect`

**Inspect a run gate**

Retrieve detailed evaluation state for a gate on a run.

#### Responses

- `200` — [`Gate`](#gate)
- `default` — [`ApiErrorEnvelope`](#apierrorenvelope)

#### Example

```bash
curl -X GET "https://buildathena.dev/api/v1/runs/{run_id}/overlay/gates/{gate_id}/inspect" \
  -H "Authorization: Bearer $ATHENA_API_KEY"
```

## Identity

### `GET /api/v1/whoami`

**Inspect the authenticated caller**

Returns the authenticated caller's identity, credential scope, and effective team/lab roles. Accepts a Team API key (`ath_team_...`), Lab API key (`ath_lab_...`), or human bearer JWT.

#### Responses

- `200` — [`WhoamiResponse`](#whoamiresponse)
- `default` — [`ApiErrorEnvelope`](#apierrorenvelope)

#### Example

```bash
curl -X GET "https://buildathena.dev/api/v1/whoami" \
  -H "Authorization: Bearer $ATHENA_API_KEY"
```

## Labs

### `GET /api/v1/labs`

**List visible labs**

List labs visible to the authenticated caller's active team (for Team/Lab API keys, scoped to the key's team).

#### Responses

- `200` — [`LabListResponse`](#lablistresponse)
- `default` — [`ApiErrorEnvelope`](#apierrorenvelope)

#### Example

```bash
curl -X GET "https://buildathena.dev/api/v1/labs" \
  -H "Authorization: Bearer $ATHENA_API_KEY"
```

### `POST /api/v1/labs`

**Create a lab**

Create a new lab in the caller's active team (requires a Team API key `ath_team_...` or human user session). Also creates an initial default session.

#### Request Body (`application/json`)

Schema: [`CreateLabRequest`](#createlabrequest)

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `description` | `string` \| `null` | no | Optional human-readable description. |
| `name` | `string` | yes | Display name for the new lab (must be non-empty). |

#### Responses

- `201` — [`CreatedLabResponse`](#createdlabresponse)
- `default` — [`ApiErrorEnvelope`](#apierrorenvelope)

#### Example

```bash
curl -X POST "https://buildathena.dev/api/v1/labs" \
  -H "Authorization: Bearer $ATHENA_API_KEY" \
  -H "Content-Type: application/json" \
  -d '{
  "description": null,
  "name": "string"
}'
```

### `GET /api/v1/labs/{lab_id}`

**Get a lab by ID**

Fetch metadata, live daemon status, and effective capabilities for one lab.

#### Responses

- `200` — [`LabSummary`](#labsummary)
- `default` — [`ApiErrorEnvelope`](#apierrorenvelope)

#### Example

```bash
curl -X GET "https://buildathena.dev/api/v1/labs/{lab_id}" \
  -H "Authorization: Bearer $ATHENA_API_KEY"
```

### `PATCH /api/v1/labs/{lab_id}`

**Update a lab**

Update a lab's name and/or description. Omitting `description` leaves it unchanged; setting `description` to `null` clears it.

#### Request Body (`application/json`)

Schema: [`LabPatch`](#labpatch)

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `description` | `string` \| `null` | no | New lab description. Omit to leave unchanged, or pass `null` to clear. |
| `name` | `string` \| `null` | no | New lab display name. |

#### Responses

- `200` — [`LabSummary`](#labsummary)
- `default` — [`ApiErrorEnvelope`](#apierrorenvelope)

#### Example

```bash
curl -X PATCH "https://buildathena.dev/api/v1/labs/{lab_id}" \
  -H "Authorization: Bearer $ATHENA_API_KEY" \
  -H "Content-Type: application/json" \
  -d '{
  "description": null,
  "name": "string"
}'
```

### `DELETE /api/v1/labs/{lab_id}`

**Delete a lab**

Permanently delete a lab and its terminal runs. Returns `204 No Content` on success.

#### Responses

- `204`: no content
- `default` — [`ApiErrorEnvelope`](#apierrorenvelope)

#### Example

```bash
curl -X DELETE "https://buildathena.dev/api/v1/labs/{lab_id}" \
  -H "Authorization: Bearer $ATHENA_API_KEY"
```

### `GET /api/v1/teams/{team_id}/labs`

**List labs in a team**

List all visible labs belonging to a specific team.

#### Responses

- `200` — [`LabListResponse`](#lablistresponse)
- `default` — [`ApiErrorEnvelope`](#apierrorenvelope)

#### Example

```bash
curl -X GET "https://buildathena.dev/api/v1/teams/{team_id}/labs" \
  -H "Authorization: Bearer $ATHENA_API_KEY"
```

### `POST /api/v1/teams/{team_id}/labs`

**Create a lab in a specific team**

Create a new lab in the specified team (requires a Team API key `ath_team_...` bound to that team, or a human user session with `CreateLab` permission).

#### Request Body (`application/json`)

Schema: [`CreateLabRequest`](#createlabrequest)

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `description` | `string` \| `null` | no | Optional human-readable description. |
| `name` | `string` | yes | Display name for the new lab (must be non-empty). |

#### Responses

- `201` — [`CreatedLabResponse`](#createdlabresponse)
- `default` — [`ApiErrorEnvelope`](#apierrorenvelope)

#### Example

```bash
curl -X POST "https://buildathena.dev/api/v1/teams/{team_id}/labs" \
  -H "Authorization: Bearer $ATHENA_API_KEY" \
  -H "Content-Type: application/json" \
  -d '{
  "description": null,
  "name": "string"
}'
```

## Models

### `GET /api/v1/labs/{lab_id}/model-routes`

**List available model routes for a lab**

List selectable inference routes, adapters, and thinking options visible to a lab.

#### Parameters

| Name | In | Type | Required | Description |
| --- | --- | --- | --- | --- |
| `include_unavailable` | `query` | `boolean` | no |  |

#### Responses

- `200` — [`LabModelRoutesResponse`](#labmodelroutesresponse)
- `default` — [`ApiErrorEnvelope`](#apierrorenvelope)

#### Example

```bash
curl -X GET "https://buildathena.dev/api/v1/labs/{lab_id}/model-routes" \
  -H "Authorization: Bearer $ATHENA_API_KEY"
```

### `GET /api/v1/teams/{team_id}/inference-connections`

**List team inference connections**

List managed and team-owned inference provider connections.

#### Responses

- `200` — [`TeamConnectionsResponse`](#teamconnectionsresponse)
- `default` — [`ApiErrorEnvelope`](#apierrorenvelope)

#### Example

```bash
curl -X GET "https://buildathena.dev/api/v1/teams/{team_id}/inference-connections" \
  -H "Authorization: Bearer $ATHENA_API_KEY"
```

### `POST /api/v1/teams/{team_id}/inference-connections`

**Create a team inference connection**

Register a team-owned inference endpoint and its model routes.

#### Request Body (`application/json`)

Schema: [`CreateConnectionBody`](#createconnectionbody)

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `auth_header_name` | `string` \| `null` | no |  |
| `auth_mode` | `string` | yes |  |
| `credential` | `string` \| `null` | no |  |
| `endpoint_url` | `string` | yes |  |
| `name` | `string` | yes |  |
| `routes` | array<[`ConnectionRouteInput`](#connectionrouteinput)> | yes |  |

#### Responses

- `201` — [`ConnectionProjection`](#connectionprojection)
- `default` — [`ApiErrorEnvelope`](#apierrorenvelope)

#### Example

```bash
curl -X POST "https://buildathena.dev/api/v1/teams/{team_id}/inference-connections" \
  -H "Authorization: Bearer $ATHENA_API_KEY" \
  -H "Content-Type: application/json" \
  -d '{
  "auth_header_name": "string",
  "auth_mode": "string",
  "credential": "string",
  "endpoint_url": "string",
  "name": "string",
  "routes": [
    {
      "adapter": "string",
      "model_id": "00000000-0000-0000-0000-000000000000",
      "thinking_options": []
    }
  ]
}'
```

### `DELETE /api/v1/teams/{team_id}/inference-connections/{connection_id}`

**Disable a team inference connection**

Disable a team-owned inference connection and retire its routes.

#### Responses

- `204`: no content
- `default` — [`ApiErrorEnvelope`](#apierrorenvelope)

#### Example

```bash
curl -X DELETE "https://buildathena.dev/api/v1/teams/{team_id}/inference-connections/{connection_id}" \
  -H "Authorization: Bearer $ATHENA_API_KEY"
```

### `PUT /api/v1/teams/{team_id}/inference-connections/{connection_id}/routes`

**Update routes on a team inference connection**

Replace the active model routes exposed by a team inference connection.

#### Request Body (`application/json`)

Schema: [`UpdateConnectionRoutesBody`](#updateconnectionroutesbody)

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `routes` | array<[`ConnectionRouteInput`](#connectionrouteinput)> | yes |  |

#### Responses

- `200` — [`ConnectionProjection`](#connectionprojection)
- `default` — [`ApiErrorEnvelope`](#apierrorenvelope)

#### Example

```bash
curl -X PUT "https://buildathena.dev/api/v1/teams/{team_id}/inference-connections/{connection_id}/routes" \
  -H "Authorization: Bearer $ATHENA_API_KEY" \
  -H "Content-Type: application/json" \
  -d '{
  "routes": [
    {
      "adapter": "string",
      "model_id": "00000000-0000-0000-0000-000000000000",
      "thinking_options": []
    }
  ]
}'
```

### `GET /api/v1/teams/{team_id}/models`

**List models in a team catalog**

List installation and team-defined inference models visible to a team.

#### Parameters

| Name | In | Type | Required | Description |
| --- | --- | --- | --- | --- |
| `include_unavailable` | `query` | `boolean` | no |  |

#### Responses

- `200` — [`TeamModelsResponse`](#teammodelsresponse)
- `default` — [`ApiErrorEnvelope`](#apierrorenvelope)

#### Example

```bash
curl -X GET "https://buildathena.dev/api/v1/teams/{team_id}/models" \
  -H "Authorization: Bearer $ATHENA_API_KEY"
```

### `POST /api/v1/teams/{team_id}/models`

**Create a custom team model**

Register a team-scoped inference model definition.

#### Request Body (`application/json`)

Schema: [`CreateModelBody`](#createmodelbody)

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `auto_compact_input_tokens` | `integer` (int64) | yes |  |
| `context_window_tokens` | `integer` (int64) | yes |  |
| `description` | `string` \| `null` | no |  |
| `label` | `string` | yes |  |
| `model_key` | `string` | yes |  |

#### Responses

- `201` — [`CatalogModel`](#catalogmodel)
- `default` — [`ApiErrorEnvelope`](#apierrorenvelope)

#### Example

```bash
curl -X POST "https://buildathena.dev/api/v1/teams/{team_id}/models" \
  -H "Authorization: Bearer $ATHENA_API_KEY" \
  -H "Content-Type: application/json" \
  -d '{
  "auto_compact_input_tokens": 0,
  "context_window_tokens": 0,
  "description": "string",
  "label": "string",
  "model_key": "string"
}'
```

### `PATCH /api/v1/teams/{team_id}/models/{model_id}`

**Update a custom team model**

Update metadata or context-window settings on a team-scoped model.

#### Request Body (`application/json`)

Schema: [`UpdateModelBody`](#updatemodelbody)

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `auto_compact_input_tokens` | `integer` (int64) | yes |  |
| `context_window_tokens` | `integer` (int64) | yes |  |
| `description` | `string` \| `null` | no |  |
| `label` | `string` | yes |  |

#### Responses

- `200` — [`UpdatedCatalogModel`](#updatedcatalogmodel)
- `default` — [`ApiErrorEnvelope`](#apierrorenvelope)

#### Example

```bash
curl -X PATCH "https://buildathena.dev/api/v1/teams/{team_id}/models/{model_id}" \
  -H "Authorization: Bearer $ATHENA_API_KEY" \
  -H "Content-Type: application/json" \
  -d '{
  "auto_compact_input_tokens": 0,
  "context_window_tokens": 0,
  "description": "string",
  "label": "string"
}'
```

### `DELETE /api/v1/teams/{team_id}/models/{model_id}`

**Disable a custom team model**

Disable a team-scoped inference model and retire its routes.

#### Responses

- `204`: no content
- `default` — [`ApiErrorEnvelope`](#apierrorenvelope)

#### Example

```bash
curl -X DELETE "https://buildathena.dev/api/v1/teams/{team_id}/models/{model_id}" \
  -H "Authorization: Bearer $ATHENA_API_KEY"
```

## Notes

### `POST /api/v1/labs/{lab_id}/notes/delete`

**Delete a lab note**

Delete a note from a lab.

#### Request Body (`application/json`)

Schema: [`Delete`](#delete)

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `note_id` | `string` (uuid) | yes |  |

#### Responses

- `200` — [`DeleteNoteResponse`](#deletenoteresponse)
- `default` — [`ApiErrorEnvelope`](#apierrorenvelope)

#### Example

```bash
curl -X POST "https://buildathena.dev/api/v1/labs/{lab_id}/notes/delete" \
  -H "Authorization: Bearer $ATHENA_API_KEY" \
  -H "Content-Type: application/json" \
  -d '{
  "note_id": "00000000-0000-0000-0000-000000000000"
}'
```

### `POST /api/v1/labs/{lab_id}/notes/get`

**Get a lab note**

Retrieve a single note and its content from a lab.

#### Request Body (`application/json`)

Schema: [`Get`](#get)

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `note_id` | `string` (uuid) | yes |  |
| `revision` | `integer` \| `null` | no |  |

#### Responses

- `200` — [`NoteEnvelope`](#noteenvelope)
- `default` — [`ApiErrorEnvelope`](#apierrorenvelope)

#### Example

```bash
curl -X POST "https://buildathena.dev/api/v1/labs/{lab_id}/notes/get" \
  -H "Authorization: Bearer $ATHENA_API_KEY" \
  -H "Content-Type: application/json" \
  -d '{
  "note_id": "00000000-0000-0000-0000-000000000000",
  "revision": 0
}'
```

### `POST /api/v1/labs/{lab_id}/notes/graph`

**Query the lab note reference graph**

Retrieve linked notes, runs, and artifacts in a lab.

#### Request Body (`application/json`)

Schema: [`NoteGraphQuery`](#notegraphquery)

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `limit` | `integer` \| `null` | no |  |
| `namespaces` | array<`string`> | no |  |
| `principal_user_id` | `string` \| `null` | no |  |
| `query` | `string` \| `null` | no |  |

#### Responses

- `200` — [`NoteGraph`](#notegraph)
- `default` — [`ApiErrorEnvelope`](#apierrorenvelope)

#### Example

```bash
curl -X POST "https://buildathena.dev/api/v1/labs/{lab_id}/notes/graph" \
  -H "Authorization: Bearer $ATHENA_API_KEY" \
  -H "Content-Type: application/json" \
  -d '{
  "limit": 0,
  "namespaces": [],
  "principal_user_id": "00000000-0000-0000-0000-000000000000",
  "query": "string"
}'
```

### `POST /api/v1/labs/{lab_id}/notes/history`

**List note revision history**

Retrieve prior revisions for a note in a lab.

#### Request Body (`application/json`)

Schema: [`History`](#history)

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `cursor` | `string` \| `null` | no |  |
| `limit` | `integer` \| `null` | no |  |
| `note_id` | `string` (uuid) | yes |  |

#### Responses

- `200` — [`NoteHistoryPage`](#notehistorypage)
- `default` — [`ApiErrorEnvelope`](#apierrorenvelope)

#### Example

```bash
curl -X POST "https://buildathena.dev/api/v1/labs/{lab_id}/notes/history" \
  -H "Authorization: Bearer $ATHENA_API_KEY" \
  -H "Content-Type: application/json" \
  -d '{
  "cursor": "string",
  "limit": 0,
  "note_id": "00000000-0000-0000-0000-000000000000"
}'
```

### `POST /api/v1/labs/{lab_id}/notes/list`

**List lab notes**

Query and list notes in a lab.

#### Request Body (`application/json`)

Schema: [`NoteQuery`](#notequery)

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `cursor` | `string` \| `null` | no |  |
| `limit` | `integer` \| `null` | no |  |
| `namespaces` | array<`string`> | no |  |
| `order` | [`NoteSortOrder`](#notesortorder) | no |  |
| `principal_user_id` | `string` \| `null` | no | Filter by the original creator, never the last editor. |
| `query` | `string` \| `null` | no |  |
| `sort_by` | [`NoteSortBy`](#notesortby) | no |  |
| `targets` | array<[`ReferenceTarget`](#referencetarget)> | no |  |

#### Responses

- `200` — [`NotePage`](#notepage)
- `default` — [`ApiErrorEnvelope`](#apierrorenvelope)

#### Example

```bash
curl -X POST "https://buildathena.dev/api/v1/labs/{lab_id}/notes/list" \
  -H "Authorization: Bearer $ATHENA_API_KEY" \
  -H "Content-Type: application/json" \
  -d '{
  "cursor": "string",
  "limit": 0,
  "namespaces": [],
  "order": "asc",
  "principal_user_id": "00000000-0000-0000-0000-000000000000",
  "query": "string",
  "sort_by": "created",
  "targets": []
}'
```

### `GET /api/v1/labs/{lab_id}/notes/memory-access`

**Get agent memory access setting**

Check whether agent memory access to notes is disabled for a lab.

#### Responses

- `200` — [`MemoryAccess`](#memoryaccess)
- `default` — [`ApiErrorEnvelope`](#apierrorenvelope)

#### Example

```bash
curl -X GET "https://buildathena.dev/api/v1/labs/{lab_id}/notes/memory-access" \
  -H "Authorization: Bearer $ATHENA_API_KEY"
```

### `PUT /api/v1/labs/{lab_id}/notes/memory-access`

**Update agent memory access setting**

Enable or disable agent memory access to notes for a lab.

#### Request Body (`application/json`)

Schema: [`MemoryAccess`](#memoryaccess)

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `memory_access_disabled` | `boolean` | yes |  |

#### Responses

- `200` — [`MemoryAccess`](#memoryaccess)
- `default` — [`ApiErrorEnvelope`](#apierrorenvelope)

#### Example

```bash
curl -X PUT "https://buildathena.dev/api/v1/labs/{lab_id}/notes/memory-access" \
  -H "Authorization: Bearer $ATHENA_API_KEY" \
  -H "Content-Type: application/json" \
  -d '{
  "memory_access_disabled": true
}'
```

### `GET /api/v1/labs/{lab_id}/notes/namespaces`

**List note namespaces in a lab**

List namespaces used by Notes and the default namespace.

#### Responses

- `200` — [`NoteNamespacesResponse`](#notenamespacesresponse)
- `default` — [`ApiErrorEnvelope`](#apierrorenvelope)

#### Example

```bash
curl -X GET "https://buildathena.dev/api/v1/labs/{lab_id}/notes/namespaces" \
  -H "Authorization: Bearer $ATHENA_API_KEY"
```

### `POST /api/v1/labs/{lab_id}/notes/save`

**Create or update a lab note**

Create a new note or save a revised version in a lab.

#### Request Body (`application/json`)

Schema: [`SaveNote`](#savenote)

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `body` | `string` | yes |  |
| `namespace` | `string` | no |  |
| `note_id` | `string` \| `null` | no |  |
| `title` | `string` | yes |  |

#### Responses

- `200` — [`NoteEnvelope`](#noteenvelope)
- `default` — [`ApiErrorEnvelope`](#apierrorenvelope)

#### Example

```bash
curl -X POST "https://buildathena.dev/api/v1/labs/{lab_id}/notes/save" \
  -H "Authorization: Bearer $ATHENA_API_KEY" \
  -H "Content-Type: application/json" \
  -d '{
  "body": "string",
  "namespace": "string",
  "note_id": "00000000-0000-0000-0000-000000000000",
  "title": "string"
}'
```

## Runs

### `GET /api/v1/labs/{lab_id}/runs`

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

### `POST /api/v1/labs/{lab_id}/runs`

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

### `POST /api/v1/labs/{lab_id}/runs/prepare-and-start`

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

### `POST /api/v1/labs/{lab_id}/runs/preview`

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

### `GET /api/v1/runs/{run_id}`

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

### `DELETE /api/v1/runs/{run_id}`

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

### `POST /api/v1/runs/{run_id}/fail`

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

### `GET /api/v1/runs/{run_id}/inspect`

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

### `POST /api/v1/runs/{run_id}/kill-nodes`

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

### `POST /api/v1/runs/{run_id}/pause`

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

### `POST /api/v1/runs/{run_id}/release-nodes`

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

### `POST /api/v1/runs/{run_id}/resume`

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

### `POST /api/v1/runs/{run_id}/start`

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

## Sessions

### `GET /api/v1/labs/{lab_id}/sessions`

**List sessions in a lab**

List active and archived sessions visible to the authenticated caller in a lab.

#### Responses

- `200` — array<[`SessionSummary`](#sessionsummary)>
- `default` — [`ApiErrorEnvelope`](#apierrorenvelope)

#### Example

```bash
curl -X GET "https://buildathena.dev/api/v1/labs/{lab_id}/sessions" \
  -H "Authorization: Bearer $ATHENA_API_KEY"
```

### `GET /api/v1/labs/{lab_id}/sessions/{session_id}`

**Get a session by ID**

Retrieve metadata and attachment summary for a session in a lab.

#### Responses

- `200` — [`SessionSummary`](#sessionsummary)
- `default` — [`ApiErrorEnvelope`](#apierrorenvelope)

#### Example

```bash
curl -X GET "https://buildathena.dev/api/v1/labs/{lab_id}/sessions/{session_id}" \
  -H "Authorization: Bearer $ATHENA_API_KEY"
```

### `GET /api/v1/labs/{lab_id}/sessions/{session_id}/agents`

**List agents in a session**

List private and controller-created agents visible to the caller in a session.

#### Responses

- `200` — array<[`AgentSummary`](#agentsummary)>
- `default` — [`ApiErrorEnvelope`](#apierrorenvelope)

#### Example

```bash
curl -X GET "https://buildathena.dev/api/v1/labs/{lab_id}/sessions/{session_id}/agents" \
  -H "Authorization: Bearer $ATHENA_API_KEY"
```

### `GET /api/v1/labs/{lab_id}/sessions/{session_id}/agents/{agent_id}`

**Get an agent in a session**

Retrieve state, model route, and authority summary for one session agent.

#### Responses

- `200` — [`AgentSummary`](#agentsummary)
- `default` — [`ApiErrorEnvelope`](#apierrorenvelope)

#### Example

```bash
curl -X GET "https://buildathena.dev/api/v1/labs/{lab_id}/sessions/{session_id}/agents/{agent_id}" \
  -H "Authorization: Bearer $ATHENA_API_KEY"
```

## Workspaces

### `GET /api/v1/workspaces`

**List workspaces in a lab**

List synced repository workspaces and connected endpoint status for a lab.

#### Parameters

| Name | In | Type | Required | Description |
| --- | --- | --- | --- | --- |
| `lab_id` | `query` | `string` (uuid) | yes |  |

#### Responses

- `200` — [`WorkspaceListResponse`](#workspacelistresponse)
- `default` — [`ApiErrorEnvelope`](#apierrorenvelope)

#### Example

```bash
curl -X GET "https://buildathena.dev/api/v1/workspaces" \
  -H "Authorization: Bearer $ATHENA_API_KEY"
```

### `GET /api/v1/workspaces/{workspace_id}`

**Get a workspace by ID**

Retrieve metadata and connected daemon status for one workspace.

#### Responses

- `200` — [`WorkspaceSummary`](#workspacesummary)
- `default` — [`ApiErrorEnvelope`](#apierrorenvelope)

#### Example

```bash
curl -X GET "https://buildathena.dev/api/v1/workspaces/{workspace_id}" \
  -H "Authorization: Bearer $ATHENA_API_KEY"
```

### `GET /api/v1/workspaces/{workspace_id}/status`

**Get live workspace status**

Retrieve live daemon connection status and readiness for a workspace.

#### Responses

- `200` — [`WorkspaceStatusResponse`](#workspacestatusresponse)
- `default` — [`ApiErrorEnvelope`](#apierrorenvelope)

#### Example

```bash
curl -X GET "https://buildathena.dev/api/v1/workspaces/{workspace_id}/status" \
  -H "Authorization: Bearer $ATHENA_API_KEY"
```

## Schemas

### `ActivePendingRequest`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `approval` | [`AgentApprovalRequest`](#agentapprovalrequest) | no |  |
| `question` | [`AgentQuestionRequest`](#agentquestionrequest) | no |  |
| `state` | [`PendingRequestState`](#pendingrequeststate) | no |  |

### `ActiveRuntime`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `pendingRequest` | [`ActivePendingRequest`](#activependingrequest) | no |  |
| `toolCalls` | array<[`ActiveToolCall`](#activetoolcall)> | no |  |
| `turnId` | `string` | no |  |
| `turnIndex` | `integer` (uint32) | no |  |
| `turnPhase` | `string` | no |  |

### `ActiveToolCall`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `state` | `string` | no |  |
| `toolIndex` | `integer` (uint32) | no |  |
| `toolName` | `string` | no |  |
| `toolUseId` | `string` | no |  |
| `turnCallId` | `string` | no |  |

### `Agent`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `activeTools` | array<`string`> | no |  |
| `activity` | `string` | no |  |
| `approvalMode` | [`AgentApprovalMode`](#agentapprovalmode) | no |  |
| `authority` | [`AgentAuthority`](#agentauthority) | no |  |
| `closedAt` | `string` (date-time) | no |  |
| `createdAt` | `string` (date-time) | no |  |
| `effectiveApprovalMode` | [`AgentApprovalMode`](#agentapprovalmode) | no |  |
| `id` | `string` | no |  |
| `memoryNamespaces` | [`MemoryNamespaces`](#memorynamespaces) | no |  |
| `modelRouteId` | `string` | no |  |
| `parentAgentId` | `string` | no |  |
| `sessionId` | `string` | no |  |
| `status` | `string` | no |  |
| `thinking` | [`ThinkingChoice`](#thinkingchoice) | no |  |

### `AgentApprovalFileChange`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `kind` | `string` | no |  |
| `path` | `string` | no |  |

### `AgentApprovalMode`

Schema: `"AGENT_APPROVAL_MODE_UNSPECIFIED"` \| `"AGENT_APPROVAL_MODE_ASK"` \| `"AGENT_APPROVAL_MODE_SKIP"` \| `"AGENT_APPROVAL_MODE_EDITS"`

### `AgentApprovalRequest`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `command` | array<`string`> | no |  |
| `cwd` | `string` | no |  |
| `fileChanges` | array<[`AgentApprovalFileChange`](#agentapprovalfilechange)> | no |  |
| `kind` | [`AgentApprovalRequestKind`](#agentapprovalrequestkind) | no |  |
| `ordinal` | `integer` (uint32) | no |  |
| `parameters` | [`Value`](#value) | no |  |
| `reason` | `string` | no |  |
| `requestId` | `string` | no |  |
| `summary` | `string` | no |  |
| `toolName` | `string` | no |  |
| `total` | `integer` (uint32) | no |  |

### `AgentApprovalRequestKind`

Schema: `"AGENT_APPROVAL_REQUEST_KIND_UNSPECIFIED"` \| `"AGENT_APPROVAL_REQUEST_KIND_COMMAND"` \| `"AGENT_APPROVAL_REQUEST_KIND_FILE_CHANGE"` \| `"AGENT_APPROVAL_REQUEST_KIND_TOOL"`

### `AgentAuthority`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `builtInRole` | [`BuiltInLabRole`](#builtinlabrole) | no |  |
| `customRoleId` | `string` | no |  |
| `owner` | [`AgentOwnerAuthority`](#agentownerauthority) | no |  |

### `AgentOwnerAuthority`

Schema: `object`

### `AgentQuestion`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `allowOther` | `boolean` | no |  |
| `header` | `string` | no |  |
| `multiSelect` | `boolean` | no |  |
| `options` | array<[`AgentQuestionOption`](#agentquestionoption)> | no |  |
| `question` | `string` | no |  |
| `questionId` | `string` | no |  |
| `secret` | `boolean` | no |  |

### `AgentQuestionOption`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `description` | `string` | no |  |
| `label` | `string` | no |  |

### `AgentQuestionRequest`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `ordinal` | `integer` (uint32) | no |  |
| `questions` | array<[`AgentQuestion`](#agentquestion)> | no |  |
| `requestId` | `string` | no |  |
| `total` | `integer` (uint32) | no |  |

### `AgentRelative`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `activeTools` | array<`string`> | no |  |
| `activity` | `string` | no |  |
| `displayName` | `string` | no |  |
| `id` | `string` | no |  |
| `ordinal` | `integer` (uint32) | no |  |
| `parentAgentId` | `string` | no |  |
| `pendingCount` | `integer` (uint32) | no |  |
| `sessionId` | `string` | no |  |
| `starterPreview` | `string` | no |  |
| `status` | `string` | no |  |

### `AgentSummary`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `activeRuntime` | [`ActiveRuntime`](#activeruntime) | no |  |
| `agent` | [`Agent`](#agent) | no |  |
| `canInteract` | `boolean` | no |  |
| `children` | array<[`AgentRelative`](#agentrelative)> | no |  |
| `delegatedRequests` | array<[`DelegatedRequest`](#delegatedrequest)> | no |  |
| `displayName` | `string` | no |  |
| `ordinal` | `integer` (uint32) | no |  |
| `pendingDirectiveCount` | `integer` (uint32) | no |  |
| `starterPreview` | `string` | no |  |
| `status` | [`SessionActivityStatus`](#sessionactivitystatus) | no |  |

### `AnyStatus`

Schema: `object`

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

### `ArtifactRef`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `artifactId` | `string` | no |  |
| `content` | [`BlobRef`](#blobref) | no |  |
| `externalUri` | `string` | no |  |
| `name` | `string` | no |  |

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

### `ArtifactWrittenEvent`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `artifactId` | `string` | no |  |
| `tags` | array<`string`> | no |  |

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

### `AttemptOutput`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `executionOutputId` | `string` | no |  |
| `outputName` | `string` | no |  |
| `valueKind` | [`OutputValueKind`](#outputvaluekind) | no |  |

### `AttemptRecoveryProjection`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `block_retry_count` | `integer` (uint64) | yes |  |
| `history_complete` | `boolean` | yes |  |
| `retries` | array<[`ExecutionRetry`](#executionretry)> | yes |  |
| `retry_count` | `integer` (uint64) | yes |  |
| `system_retry_count` | `integer` (uint64) | yes |  |

### `AttemptStatus`

Schema: `"ATTEMPT_STATUS_UNSPECIFIED"` \| `"ATTEMPT_STATUS_PENDING"` \| `"ATTEMPT_STATUS_PENDING_PLACEMENT"` \| `"ATTEMPT_STATUS_CONTEXT_PENDING"` \| `"ATTEMPT_STATUS_DISPATCHED"` \| `"ATTEMPT_STATUS_RUNNING"` \| `"ATTEMPT_STATUS_KILLING"` \| `"ATTEMPT_STATUS_SUCCEEDED"` \| `"ATTEMPT_STATUS_FAILED"` \| `"ATTEMPT_STATUS_SKIPPED"` \| `"ATTEMPT_STATUS_KILLED"`

### `AttemptStatusEvent`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `effectiveCacheKey` | `string` | no |  |
| `message` | `string` | no |  |
| `outputs` | array<[`AttemptOutput`](#attemptoutput)> | no |  |
| `resolutionOrigin` | [`OutputResolutionOrigin`](#outputresolutionorigin) | no |  |
| `status` | [`AttemptStatus`](#attemptstatus) | no |  |

### `AttemptStatusPredicate`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `any` | [`AnyStatus`](#anystatus) | no |  |
| `block` | [`BlockRef`](#blockref) | no |  |
| `node` | `string` | no |  |
| `status` | [`AttemptStatus`](#attemptstatus) | no |  |

### `AuditLogEntry`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `action` | `string` | yes |  |
| `created_at` | `string` | yes |  |
| `details` | any JSON | no |  |
| `id` | `string` (uuid) | yes |  |
| `ip_address` | `string` \| `null` | no |  |
| `lab_id` | `string` \| `null` | no |  |
| `resource_id` | `string` | yes |  |
| `resource_type` | `string` | yes |  |
| `user_id` | `string` \| `null` | no |  |

### `AuditLogResponse`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `entries` | array<[`AuditLogEntry`](#auditlogentry)> | yes |  |
| `total` | `integer` (uint) | yes |  |

### `AuditQuery`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `action` | `string` \| `null` | no |  |
| `limit` | `integer` (int64) | no |  |
| `offset` | `integer` (int64) | no |  |
| `resource_type` | `string` \| `null` | no |  |

### `AvailabilityQuery`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `include_unavailable` | `boolean` | no |  |

### `BackendDepth`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `backend` | [`ExecutionBackend`](#executionbackend) | no |  |
| `depth` | `integer` (uint32) | no |  |

### `BlobRef`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `blobId` | `string` | no |  |
| `codec` | `string` | no |  |
| `contentDigest` | `string` | no |  |
| `mediaType` | `string` | no |  |
| `sizeBytes` | `string` (uint64) | no |  |

### `BlockRef`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `blockKey` | `string` | no |  |
| `repoUrl` | `string` | no |  |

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

### `BuiltInLabRole`

Schema: `"BUILT_IN_LAB_ROLE_UNSPECIFIED"` \| `"BUILT_IN_LAB_ROLE_ADMIN"` \| `"BUILT_IN_LAB_ROLE_EDITOR"` \| `"BUILT_IN_LAB_ROLE_VIEWER"`

### `ByHashQuery`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `lab_id` | `string` (uuid) | yes |  |

### `CatalogModel`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `auto_compact_input_tokens` | `integer` (int64) | yes |  |
| `context_window_tokens` | `integer` (int64) | yes |  |
| `description` | `string` \| `null` | no |  |
| `id` | `string` (uuid) | yes |  |
| `label` | `string` | yes |  |
| `model_key` | `string` | yes |  |
| `name` | `string` | yes |  |
| `provenance` | `string` | yes |  |
| `routes` | array<[`RouteProjection`](#routeprojection)> | yes |  |
| `scope` | `string` | yes |  |

### `CompoundOperator`

Schema: `"COMPOUND_OPERATOR_UNSPECIFIED"` \| `"COMPOUND_OPERATOR_AND"` \| `"COMPOUND_OPERATOR_OR"`

### `CompoundPredicate`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `operator` | [`CompoundOperator`](#compoundoperator) | no |  |
| `predicates` | array<[`GatePredicate`](#gatepredicate)> | no |  |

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

### `ConnectionProjection`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `auth_header_name` | `string` \| `null` | no |  |
| `auth_mode` | `string` | yes |  |
| `credential_configured` | `boolean` | yes |  |
| `endpoint_url` | `string` \| `null` | no |  |
| `id` | `string` (uuid) | yes |  |
| `is_active` | `boolean` | yes |  |
| `last_used_at` | `string` \| `null` | no |  |
| `name` | `string` | yes |  |
| `read_only` | `boolean` | yes |  |
| `routes` | array<[`ConnectionRouteProjection`](#connectionrouteprojection)> | yes |  |
| `scope` | `string` | yes |  |

### `ConnectionRouteInput`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `adapter` | `string` | yes |  |
| `model_id` | `string` (uuid) | yes |  |
| `thinking_options` | array<[`ThinkingChoice`](#thinkingchoice)> | no |  |

### `ConnectionRouteModel`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `id` | `string` (uuid) | yes |  |
| `label` | `string` | yes |  |
| `model_key` | `string` | yes |  |

### `ConnectionRouteProjection`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `adapter` | `string` | yes |  |
| `id` | `string` (uuid) | yes |  |
| `model` | [`ConnectionRouteModel`](#connectionroutemodel) | yes |  |
| `thinking_options` | array<[`ThinkingChoice`](#thinkingchoice)> | yes |  |

### `CreateConnectionBody`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `auth_header_name` | `string` \| `null` | no |  |
| `auth_mode` | `string` | yes |  |
| `credential` | `string` \| `null` | no |  |
| `endpoint_url` | `string` | yes |  |
| `name` | `string` | yes |  |
| `routes` | array<[`ConnectionRouteInput`](#connectionrouteinput)> | yes |  |

### `CreateGateRequest`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `actions` | array<[`GateAction`](#gateaction)> | no |  |
| `budget` | [`GateBudget`](#gatebudget) | no |  |
| `description` | `string` | no |  |
| `idempotency_key` | `string` | yes |  |
| `inputSchemaJson` | `string` | no |  |
| `name` | `string` | no |  |
| `predicate` | [`GatePredicate`](#gatepredicate) | no |  |

### `CreateLabRequest`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `description` | `string` \| `null` | no | Optional human-readable description. |
| `name` | `string` | yes | Display name for the new lab (must be non-empty). |

### `CreateModelBody`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `auto_compact_input_tokens` | `integer` (int64) | yes |  |
| `context_window_tokens` | `integer` (int64) | yes |  |
| `description` | `string` \| `null` | no |  |
| `label` | `string` | yes |  |
| `model_key` | `string` | yes |  |

### `CreateProviderBody`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `config` | `object` | no |  |
| `description` | `string` \| `null` | no |  |
| `name` | `string` | yes |  |
| `provider_type` | `string` | yes |  |
| `value` | `string` \| `null` | no |  |

### `CreateSecretBody`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `description` | `string` \| `null` | no |  |
| `name` | `string` | yes |  |
| `value` | `string` | yes |  |

### `CreatedLabResponse`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `capabilities` | [`LabSummaryCapabilities`](#labsummarycapabilities) | yes |  |
| `created_at` | `string` | yes |  |
| `creator_id` | `string` (uuid) | yes |  |
| `daemon_status` | `string` | yes |  |
| `default_branch` | `string` | yes |  |
| `description` | `string` \| `null` | no |  |
| `id` | `string` (uuid) | yes |  |
| `initial_session_id` | `string` (uuid) | yes | ID of the default session created alongside the lab. |
| `name` | `string` | yes |  |
| `slug` | `string` | yes |  |
| `team_id` | `string` (uuid) | yes |  |
| `updated_at` | `string` \| `null` | no |  |

### `CredentialJson`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `config` | any JSON | no |  |
| `created_at` | `string` \| `null` | no |  |
| `created_by` | `string` \| `null` | no |  |
| `credential_type` | `string` | yes |  |
| `description` | `string` \| `null` | no |  |
| `id` | `string` (uuid) | yes |  |
| `is_active` | `boolean` | yes |  |
| `lab_id` | `string` (uuid) | yes |  |
| `last_accessed_at` | `string` \| `null` | no |  |
| `name` | `string` | yes |  |
| `provider_type` | `string` \| `null` | no |  |
| `updated_at` | `string` \| `null` | no |  |

### `CredentialList`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `credentials` | array<[`CredentialJson`](#credentialjson)> | yes |  |
| `total` | `integer` (uint) | yes |  |

### `CredentialPatch`

Omission preserves a field. Only description accepts null, which clears it.

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `config` | `object` \| `null` | no |  |
| `description` | `string` \| `null` | no |  |
| `is_active` | `boolean` \| `null` | no |  |
| `name` | `string` \| `null` | no |  |
| `value` | `string` \| `null` | no |  |

### `DelegatedRequest`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `agentId` | `string` | no |  |
| `agentName` | `string` | no |  |
| `agentOrdinal` | `integer` (uint32) | no |  |
| `agentStarterPreview` | `string` | no |  |
| `branchName` | `string` | no |  |
| `pending` | [`ActivePendingRequest`](#activependingrequest) | no |  |
| `repoId` | `string` | no |  |
| `sessionId` | `string` | no |  |
| `sessionTitle` | `string` | no |  |
| `worktreePath` | `string` | no |  |

### `Delete`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `note_id` | `string` (uuid) | yes |  |

### `DeleteNoteResponse`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `deleted` | `boolean` | yes |  |
| `note_id` | `string` (uuid) | yes |  |

### `DeleteRunResponse`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `deleted_artifacts` | `integer` (uint32) | yes |  |
| `deleted_events` | `integer` (uint32) | yes |  |
| `deleted_execution_attempts` | `integer` (uint32) | yes |  |
| `deleted_gates` | `integer` (uint32) | yes |  |
| `deleted_runs` | `integer` (uint32) | yes |  |

### `EncodedValue`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `blob` | [`BlobRef`](#blobref) | no |  |
| `codec` | `string` | no |  |
| `inlineBytes` | `string` (byte) | no |  |
| `mediaType` | `string` | no |  |
| `schemaUri` | `string` | no |  |

### `ExecutionBackend`

Schema: `"process"` \| `"docker"` \| `"kubernetes"`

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

### `Gate`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `activeFromSequence` | `string` (uint64) | no |  |
| `createdAt` | `string` (date-time) | no |  |
| `createdBy` | `string` | no |  |
| `definition` | [`GateDefinition`](#gatedefinition) | no |  |
| `id` | `string` | no |  |
| `predicateDisplay` | [`GatePredicateDisplayNode`](#gatepredicatedisplaynode) | no |  |
| `predicateSummary` | `string` | no |  |
| `resolvedWakeAgentId` | `string` | no |  |
| `retiredFromSequence` | `string` (uint64) | no |  |
| `runId` | `string` | no |  |
| `source` | [`GateSource`](#gatesource) | no |  |
| `updatedAt` | `string` (date-time) | no |  |

### `GateAction`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `hold` | [`HoldGateAction`](#holdgateaction) | no |  |
| `kill` | [`KillGateAction`](#killgateaction) | no |  |
| `pause` | [`PauseGateAction`](#pausegateaction) | no |  |
| `resume` | [`ResumeGateAction`](#resumegateaction) | no |  |
| `start` | [`StartGateAction`](#startgateaction) | no |  |
| `wake` | [`WakeGateAction`](#wakegateaction) | no |  |
| `webhook` | [`WebhookGateAction`](#webhookgateaction) | no |  |

### `GateActionKind`

Schema: `"GATE_ACTION_KIND_UNSPECIFIED"` \| `"GATE_ACTION_KIND_PAUSE"` \| `"GATE_ACTION_KIND_HOLD"` \| `"GATE_ACTION_KIND_KILL"` \| `"GATE_ACTION_KIND_WAKE"` \| `"GATE_ACTION_KIND_START"` \| `"GATE_ACTION_KIND_RESUME"` \| `"GATE_ACTION_KIND_WEBHOOK"`

### `GateActionResult`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `action` | [`GateActionKind`](#gateactionkind) | no |  |
| `agentId` | `string` | no |  |
| `delivery` | `string` | no |  |
| `nodeIds` | array<`string`> | no |  |
| `outcome` | `string` | no |  |
| `reason` | `string` | no |  |
| `status` | [`GateActionStatus`](#gateactionstatus) | no |  |
| `targetCount` | `integer` (uint32) | no |  |

### `GateActionStatus`

Schema: `"GATE_ACTION_STATUS_UNSPECIFIED"` \| `"GATE_ACTION_STATUS_PENDING"` \| `"GATE_ACTION_STATUS_SUCCEEDED"` \| `"GATE_ACTION_STATUS_SKIPPED"` \| `"GATE_ACTION_STATUS_FAILED"`

### `GateBudget`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `remaining` | `string` (uint64) | no |  |
| `unlimited` | [`UnlimitedGateBudget`](#unlimitedgatebudget) | no |  |

### `GateBudgetSetEvent`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `activeFromSequence` | `string` (uint64) | no |  |
| `budgetAfter` | [`GateBudget`](#gatebudget) | no |  |
| `budgetBefore` | [`GateBudget`](#gatebudget) | no |  |
| `gateId` | `string` | no |  |
| `gateName` | `string` | no |  |

### `GateCreatedEvent`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `actions` | array<[`GateAction`](#gateaction)> | no |  |
| `budget` | [`GateBudget`](#gatebudget) | no |  |
| `gateId` | `string` | no |  |
| `gateName` | `string` | no |  |
| `source` | [`GateSource`](#gatesource) | no |  |

### `GateDefinition`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `actions` | array<[`GateAction`](#gateaction)> | no |  |
| `budget` | [`GateBudget`](#gatebudget) | no |  |
| `description` | `string` | no |  |
| `inputSchemaJson` | `string` | no |  |
| `name` | `string` | no |  |
| `predicate` | [`GatePredicate`](#gatepredicate) | no |  |

### `GateErrorEvent`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `failure` | [`Failure`](#failure) | no |  |
| `gateIds` | array<`string`> | no |  |
| `triggerEventId` | `string` (uint64) | no |  |

### `GateEvent`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `budgetSet` | [`GateBudgetSetEvent`](#gatebudgetsetevent) | no |  |
| `created` | [`GateCreatedEvent`](#gatecreatedevent) | no |  |
| `error` | [`GateErrorEvent`](#gateerrorevent) | no |  |
| `fired` | [`GateFiredEvent`](#gatefiredevent) | no |  |
| `resolved` | [`GateResolvedEvent`](#gateresolvedevent) | no |  |
| `retired` | [`GateRetiredEvent`](#gateretiredevent) | no |  |

### `GateFiredEvent`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `actions` | array<[`GateActionResult`](#gateactionresult)> | no |  |
| `budgetAfter` | [`GateBudget`](#gatebudget) | no |  |
| `budgetBefore` | [`GateBudget`](#gatebudget) | no |  |
| `gateFiringId` | `string` | no |  |
| `gateId` | `string` | no |  |
| `gateName` | `string` | no |  |
| `triggerEventId` | `string` (uint64) | no |  |
| `triggerRunSequence` | `string` (uint64) | no |  |

### `GateFiring`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `actions` | array<[`GateFiringAction`](#gatefiringaction)> | no |  |
| `budgetAfter` | [`GateBudget`](#gatebudget) | no |  |
| `budgetBefore` | [`GateBudget`](#gatebudget) | no |  |
| `decisions` | array<[`GateFiringDecision`](#gatefiringdecision)> | no |  |
| `firedAt` | `string` (date-time) | no |  |
| `firingId` | `string` | no |  |
| `gateId` | `string` | no |  |
| `hasOpenReviews` | `boolean` | no |  |
| `resolvedAt` | `string` (date-time) | no |  |
| `triggerEvent` | [`RunEvent`](#runevent) | no |  |

### `GateFiringAction`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `actionIndex` | `integer` (uint32) | no |  |
| `result` | [`GateActionResult`](#gateactionresult) | no |  |
| `runResults` | array<[`GateRunActionResult`](#gaterunactionresult)> | no |  |

### `GateFiringDecision`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `inputJson` | `string` | no |  |
| `nodeIds` | array<`string`> | no |  |
| `resolvedAt` | `string` (date-time) | no |  |
| `runId` | `string` | no |  |

### `GateFiringList`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `firings` | array<[`GateFiring`](#gatefiring)> | no |  |
| `hasMore` | `boolean` | no |  |
| `nextBeforeSequence` | `string` (uint64) | no |  |

### `GateList`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `gates` | array<[`Gate`](#gate)> | no |  |
| `hasMore` | `boolean` | no |  |
| `total` | `string` (uint64) | no |  |

### `GatePredicate`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `attemptStatus` | [`AttemptStatusPredicate`](#attemptstatuspredicate) | no |  |
| `compound` | [`CompoundPredicate`](#compoundpredicate) | no |  |
| `gateReference` | [`GateReferencePredicate`](#gatereferencepredicate) | no |  |
| `metricThreshold` | [`MetricThresholdPredicate`](#metricthresholdpredicate) | no |  |
| `metricWindow` | [`MetricWindowPredicate`](#metricwindowpredicate) | no |  |
| `not` | [`NotPredicate`](#notpredicate) | no |  |
| `runStatus` | [`RunStatusPredicate`](#runstatuspredicate) | no |  |

### `GatePredicateDisplayNode`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `block` | [`BlockRef`](#blockref) | no |  |
| `children` | array<[`GatePredicateDisplayNode`](#gatepredicatedisplaynode)> | no |  |
| `detail` | `string` | no |  |
| `gateId` | `string` | no |  |
| `label` | `string` | no |  |

### `GateReferencePredicate`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `gateId` | `string` | no |  |

### `GateResolvedEvent`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `gateFiringId` | `string` | no |  |
| `gateId` | `string` | no |  |
| `gateName` | `string` | no |  |
| `payloadJson` | `string` | no |  |

### `GateRetiredEvent`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `effectiveThroughSequence` | `string` (uint64) | no |  |
| `gateId` | `string` | no |  |
| `gateName` | `string` | no |  |
| `retiredFromSequence` | `string` (uint64) | no |  |

### `GateRunActionResult`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `result` | [`GateActionResult`](#gateactionresult) | no |  |
| `runId` | `string` | no |  |

### `GateRunTargets`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `runIds` | array<`string`> | no |  |

### `GateSource`

Schema: `"GATE_SOURCE_UNSPECIFIED"` \| `"GATE_SOURCE_PROFILE"` \| `"GATE_SOURCE_RUNTIME"`

### `Get`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `note_id` | `string` (uuid) | yes |  |
| `revision` | `integer` \| `null` | no |  |

### `History`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `cursor` | `string` \| `null` | no |  |
| `limit` | `integer` \| `null` | no |  |
| `note_id` | `string` (uuid) | yes |  |

### `HoldGateAction`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `block` | [`BlockRef`](#blockref) | no |  |
| `node` | `string` | no |  |
| `runs` | [`GateRunTargets`](#gateruntargets) | no |  |

### `InlineBytes`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `data` | `string` (byte) | no |  |
| `mediaType` | `string` | no |  |

### `KillGateAction`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `block` | [`BlockRef`](#blockref) | no |  |
| `node` | `string` | no |  |
| `run` | [`KillRun`](#killrun) | no |  |
| `runs` | [`GateRunTargets`](#gateruntargets) | no |  |

### `KillNodesResponse`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `killed_nodes` | array<`string`> | yes |  |
| `run_id` | `string` (uuid) | yes |  |

### `KillRun`

Schema: `object`

### `LabListResponse`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `labs` | array<[`LabSummary`](#labsummary)> | yes |  |
| `total` | `integer` (uint) | yes |  |

### `LabModelRoutesResponse`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `default_route_id` | `string` \| `null` | no |  |
| `effective_default_route_id` | `string` \| `null` | no |  |
| `routes` | array<[`RouteProjection`](#routeprojection)> | yes |  |
| `unrouted_models` | array<[`RouteModel`](#routemodel)> | yes |  |

### `LabPatch`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `description` | `string` \| `null` | no | New lab description. Omit to leave unchanged, or pass `null` to clear. |
| `name` | `string` \| `null` | no | New lab display name. |

### `LabSummary`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `capabilities` | [`LabSummaryCapabilities`](#labsummarycapabilities) | yes |  |
| `created_at` | `string` | yes |  |
| `creator_id` | `string` (uuid) | yes |  |
| `daemon_status` | `string` | yes |  |
| `default_branch` | `string` | yes |  |
| `description` | `string` \| `null` | no |  |
| `id` | `string` (uuid) | yes |  |
| `name` | `string` | yes |  |
| `slug` | `string` | yes |  |
| `team_id` | `string` (uuid) | yes |  |
| `updated_at` | `string` \| `null` | no |  |

### `LabSummaryCapabilities`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `can_delete_lab` | `boolean` | yes |  |
| `can_manage_access` | `boolean` | yes |  |
| `can_manage_api_credentials` | `boolean` | yes |  |
| `can_manage_notes` | `boolean` | yes |  |
| `can_manage_roles` | `boolean` | yes |  |
| `can_manage_sessions` | `boolean` | yes |  |
| `can_update_lab` | `boolean` | yes |  |
| `can_view_access` | `boolean` | yes |  |
| `can_view_api_credentials` | `boolean` | yes |  |
| `can_view_roles` | `boolean` | yes |  |

### `LatestProgressItemResponse`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `created_at` | `string` (date-time) | yes |  |
| `current` | any JSON | yes |  |
| `event_id` | `string` | yes |  |
| `message` | any JSON | yes |  |
| `total` | any JSON | yes |  |

### `LatestProgressQuery`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `run_id` | `string` | yes |  |

### `LatestProgressResponse`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `progress` | `object` | yes |  |

### `ListGateFiringsQuery`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `before_sequence` | `integer` \| `null` | no |  |
| `limit` | `integer` \| `null` | no |  |

### `ListGatesQuery`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `active_only` | `boolean` | no |  |

### `ListMetricSeriesRequest`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `cursor` | `string` \| `null` | no |  |
| `limit` | `integer` \| `null` | no |  |
| `metric_names` | `array` \| `null` | no |  |
| `node_id` | `string` \| `null` | no |  |
| `run_ids` | array<`string`> | no |  |
| `target` | [`NodeTarget`](#nodetarget) \| `null` | no |  |

### `ListQuery`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `lab_id` | `string` (uuid) | yes |  |

### `ListQuery2`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `lab_id` | `string` (uuid) | yes |  |
| `limit` | `integer` (int64) | no |  |
| `mime_type` | `string` \| `null` | no |  |
| `node_id` | `string` \| `null` | no |  |
| `offset` | `integer` (int64) | no |  |
| `run_id` | `string` \| `null` | no |  |
| `run_ids` | `string` \| `null` | no |  |
| `sort_by` | [`ArtifactSortBy`](#artifactsortby) | no |  |
| `sort_order` | [`ArtifactSortOrder`](#artifactsortorder) | no |  |

### `ListQuery3`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `active_only` | `boolean` | no |  |
| `credential_type` | `string` \| `null` | no |  |
| `provider_type` | `string` \| `null` | no |  |

### `ListRef`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `executionOutputId` | `string` | no |  |
| `itemCount` | `string` (uint64) | no |  |

### `ListValue`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `items` | array<[`Value`](#value)> | no |  |

### `LogEvent`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `level` | [`LogLevel`](#loglevel) | no |  |
| `message` | `string` | no |  |
| `source` | `string` | no |  |
| `traceback` | `string` | no |  |

### `LogLevel`

Schema: `"LOG_LEVEL_UNSPECIFIED"` \| `"LOG_LEVEL_DEBUG"` \| `"LOG_LEVEL_INFO"` \| `"LOG_LEVEL_WARNING"` \| `"LOG_LEVEL_ERROR"`

### `MemoryAccess`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `memory_access_disabled` | `boolean` | yes |  |

### `MemoryNamespaces`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `names` | array<`string`> | no |  |

### `MetricComparisonOperator`

Schema: `"METRIC_COMPARISON_OPERATOR_UNSPECIFIED"` \| `"METRIC_COMPARISON_OPERATOR_LESS_THAN"` \| `"METRIC_COMPARISON_OPERATOR_LESS_THAN_OR_EQUAL"` \| `"METRIC_COMPARISON_OPERATOR_GREATER_THAN"` \| `"METRIC_COMPARISON_OPERATOR_GREATER_THAN_OR_EQUAL"` \| `"METRIC_COMPARISON_OPERATOR_EQUAL"` \| `"METRIC_COMPARISON_OPERATOR_NOT_EQUAL"`

### `MetricEvent`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `step` | `number` | no |  |
| `value` | `number` | no |  |

### `MetricPoint`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `created_at` | `string` | yes |  |
| `event_id` | `string` | yes |  |
| `execution_attempt_id` | `string` \| `null` | yes |  |
| `run_sequence` | `string` | yes |  |
| `step` | `number` \| `null` | yes |  |
| `value` | `number` (double) | yes |  |

### `MetricPointPage`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `has_more` | `boolean` | yes |  |
| `next_cursor` | `string` \| `null` | yes |  |
| `points` | array<[`MetricPoint`](#metricpoint)> | yes |  |
| `sampled` | `boolean` | yes |  |
| `series` | [`MetricSeriesKey`](#metricserieskey) | yes |  |
| `snapshot_upper_sequence` | `string` | yes |  |
| `source_point_count` | `integer` (uint64) | yes |  |

### `MetricPointReadMode`

**Variant 1**

Schema: `object`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `kind` | `"sampled"` | yes |  |
| `max_points` | `integer` \| `null` | no |  |

**Variant 2**

Schema: `object`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `cursor` | `string` \| `null` | no |  |
| `direction` | [`RunEventQueryDirection`](#runeventquerydirection) | no |  |
| `kind` | `"raw"` | yes |  |
| `limit` | `integer` \| `null` | no |  |
| `step` | `number` \| `null` | no |  |

### `MetricReducer`

Schema: `"METRIC_REDUCER_UNSPECIFIED"` \| `"METRIC_REDUCER_SLOPE"` \| `"METRIC_REDUCER_MEAN"` \| `"METRIC_REDUCER_MIN"` \| `"METRIC_REDUCER_MAX"` \| `"METRIC_REDUCER_STANDARD_DEVIATION"`

### `MetricSeriesKey`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `name` | `string` | yes |  |
| `node_id` | `string` \| `null` | yes |  |
| `run_id` | `string` | yes |  |

### `MetricSeriesListResult`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `next_cursor` | `string` \| `null` | yes |  |
| `series` | array<[`MetricSeriesSummary`](#metricseriessummary)> | yes |  |

### `MetricSeriesRequestKey`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `name` | `string` | yes |  |
| `node_id` | `string` \| `null` | no |  |
| `run_id` | `string` | yes |  |

### `MetricSeriesSummary`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `first` | [`MetricPoint`](#metricpoint) | yes |  |
| `key` | [`MetricSeriesKey`](#metricserieskey) | yes |  |
| `latest` | [`MetricPoint`](#metricpoint) | yes |  |
| `point_count` | `integer` (uint64) | yes |  |

### `MetricThresholdPredicate`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `block` | [`BlockRef`](#blockref) | no |  |
| `metricName` | `string` | no |  |
| `node` | `string` | no |  |
| `operator` | [`MetricComparisonOperator`](#metriccomparisonoperator) | no |  |
| `threshold` | `number` | no |  |

### `MetricWindowPredicate`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `block` | [`BlockRef`](#blockref) | no |  |
| `metricName` | `string` | no |  |
| `node` | `string` | no |  |
| `operator` | [`MetricComparisonOperator`](#metriccomparisonoperator) | no |  |
| `reducer` | [`MetricReducer`](#metricreducer) | no |  |
| `threshold` | `number` | no |  |
| `window` | `integer` (uint32) | no |  |

### `NodeIdsBody`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `node_ids` | array<`string`> | yes |  |

### `NodeTarget`

**Variant 1**

Schema: `object`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `node` | `string` | yes |  |

**Variant 2**

Schema: `object`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `block` | [`BlockRef`](#blockref) | yes |  |

### `NodesHeldEvent`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `gateFiringId` | `string` | no |  |
| `gateId` | `string` | no |  |
| `gateName` | `string` | no |  |
| `nodeIds` | array<`string`> | no |  |

### `NodesReleasedEvent`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `nodeIds` | array<`string`> | no |  |
| `releasedByUserId` | `string` | no |  |
| `source` | `string` | no |  |

### `NotPredicate`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `predicate` | [`GatePredicate`](#gatepredicate) | no |  |

### `Note`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `body` | `string` | yes |  |
| `created_at` | `string` (date-time) | yes |  |
| `created_by_user_id` | `string` (uuid) | yes |  |
| `edited_by_user_id` | `string` (uuid) | yes |  |
| `id` | `string` (uuid) | yes |  |
| `lab_id` | `string` (uuid) | yes |  |
| `namespace` | `string` | yes |  |
| `revision` | `integer` (int64) | yes |  |
| `targets` | array<[`ReferenceTarget`](#referencetarget)> | yes |  |
| `title` | `string` | yes |  |
| `updated_at` | `string` (date-time) | yes |  |

### `NoteEnvelope`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `note` | [`Note`](#note) | yes |  |

### `NoteGraph`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `edges` | array<[`NoteGraphEdge`](#notegraphedge)> | yes |  |
| `nodes` | array<[`NoteGraphNode`](#notegraphnode)> | yes |  |
| `partial` | `boolean` | yes |  |

### `NoteGraphEdge`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `source` | `string` (uuid) | yes |  |
| `target` | `string` (uuid) | yes |  |

### `NoteGraphNode`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `id` | `string` (uuid) | yes |  |
| `namespace` | `string` | yes |  |
| `title` | `string` | yes |  |

### `NoteGraphQuery`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `limit` | `integer` \| `null` | no |  |
| `namespaces` | array<`string`> | no |  |
| `principal_user_id` | `string` \| `null` | no |  |
| `query` | `string` \| `null` | no |  |

### `NoteHistoryPage`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `next_cursor` | `string` \| `null` | no |  |
| `revisions` | array<[`NoteRevisionMetadata`](#noterevisionmetadata)> | yes |  |

### `NoteNamespacesResponse`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `namespaces` | array<`string`> | yes |  |

### `NotePage`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `next_cursor` | `string` \| `null` | no |  |
| `notes` | array<[`NotePreview`](#notepreview)> | yes |  |

### `NotePreview`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `body` | `string` | yes |  |
| `body_truncated` | `boolean` | yes |  |
| `id` | `string` (uuid) | yes |  |
| `namespace` | `string` | yes |  |
| `targets` | array<[`ReferenceTarget`](#referencetarget)> | yes |  |
| `title` | `string` | yes |  |
| `updated_at` | `string` (date-time) | yes |  |

### `NoteQuery`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `cursor` | `string` \| `null` | no |  |
| `limit` | `integer` \| `null` | no |  |
| `namespaces` | array<`string`> | no |  |
| `order` | [`NoteSortOrder`](#notesortorder) | no |  |
| `principal_user_id` | `string` \| `null` | no | Filter by the original creator, never the last editor. |
| `query` | `string` \| `null` | no |  |
| `sort_by` | [`NoteSortBy`](#notesortby) | no |  |
| `targets` | array<[`ReferenceTarget`](#referencetarget)> | no |  |

### `NoteRevisionMetadata`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `created_at` | `string` (date-time) | yes |  |
| `edited_by_user_id` | `string` (uuid) | yes |  |
| `revision` | `integer` (int64) | yes |  |
| `title` | `string` | yes |  |

### `NoteSortBy`

Schema: `"created"` \| `"updated"`

### `NoteSortOrder`

Schema: `"asc"` \| `"desc"`

### `NullValue`

Schema: `object`

### `ObjectField`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `name` | `string` | no |  |
| `value` | [`Value`](#value) | no |  |

### `ObjectValue`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `fields` | array<[`ObjectField`](#objectfield)> | no |  |

### `OutputResolutionOrigin`

Schema: `"OUTPUT_RESOLUTION_ORIGIN_UNSPECIFIED"` \| `"OUTPUT_RESOLUTION_ORIGIN_EXECUTED"` \| `"OUTPUT_RESOLUTION_ORIGIN_CACHED"` \| `"OUTPUT_RESOLUTION_ORIGIN_SEEDED"` \| `"OUTPUT_RESOLUTION_ORIGIN_RUN_PROJECTION"`

### `OutputValueKind`

Schema: `"OUTPUT_VALUE_KIND_UNSPECIFIED"` \| `"OUTPUT_VALUE_KIND_BLOB"` \| `"OUTPUT_VALUE_KIND_ARTIFACT"`

### `PauseGateAction`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `runs` | [`GateRunTargets`](#gateruntargets) | no |  |

### `PauseGateRef`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `gateFiringId` | `string` | no |  |
| `gateId` | `string` | no |  |

### `PendingRequestState`

Schema: `"PENDING_REQUEST_STATE_UNSPECIFIED"` \| `"PENDING_REQUEST_STATE_PENDING"` \| `"PENDING_REQUEST_STATE_RESPONSE_QUEUED"` \| `"PENDING_REQUEST_STATE_RESOLVED"` \| `"PENDING_REQUEST_STATE_CANCELLED"`

### `PlacementQueueDepthEvent`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `attemptId` | `string` | no |  |
| `backends` | array<[`ExecutionBackend`](#executionbackend)> | no |  |
| `computePoolId` | `string` | no |  |
| `depthByBackend` | array<[`BackendDepth`](#backenddepth)> | no |  |
| `enqueuedAt` | `string` (date-time) | no |  |
| `poolDepth` | `integer` (uint32) | no |  |
| `queueDepth` | `integer` (uint32) | no |  |
| `queueExpiresAt` | `string` (date-time) | no |  |
| `resourceClass` | `string` | no |  |

### `ProgressEvent`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `current` | `string` (uint64) | no |  |
| `message` | `string` | no |  |
| `total` | `string` (uint64) | no |  |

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

### `ReadMetricPointsRequest`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `mode` | [`MetricPointReadMode`](#metricpointreadmode) | yes |  |
| `series` | [`MetricSeriesRequestKey`](#metricseriesrequestkey) | yes |  |

### `ReferenceTarget`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `id` | `string` (uuid) | yes |  |
| `type` | [`ReferenceType`](#referencetype) | yes |  |

### `ReferenceType`

Schema: `"note"` \| `"session"` \| `"agent"` \| `"run"` \| `"artifact"` \| `"gate"` \| `"inspector"`

### `ReleaseNodesBody`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `expected_review_ids` | `object` | yes |  |
| `input` | JSON (schema unspecified) | no |  |
| `node_ids` | array<`string`> | yes |  |

### `Repo`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `canonicalRef` | `string` | no |  |
| `name` | `string` | no |  |

### `ResumeGateAction`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `runs` | [`GateRunTargets`](#gateruntargets) | no |  |

### `ResumeRunBody`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `expected_review_id` | `string` | yes |  |
| `input` | JSON (schema unspecified) | no |  |

### `RetireGateRequest`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `idempotency_key` | `string` | yes |  |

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

### `RouteConnection`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `id` | `string` (uuid) | yes |  |
| `name` | `string` | yes |  |
| `scope` | `string` | yes |  |

### `RouteModel`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `description` | `string` \| `null` | no |  |
| `id` | `string` (uuid) | yes |  |
| `label` | `string` | yes |  |
| `model_key` | `string` | yes |  |
| `name` | `string` | yes |  |

### `RouteProjection`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `connection` | [`RouteConnection`](#routeconnection) | yes |  |
| `display_label` | `string` | yes |  |
| `id` | `string` (uuid) | yes |  |
| `model` | [`RouteModel`](#routemodel) | yes |  |
| `selectable` | `boolean` | yes |  |
| `thinking_options` | array<[`ThinkingChoice`](#thinkingchoice)> | yes |  |
| `unavailable_reason` | [`UnavailableReason`](#unavailablereason) \| `null` | no |  |

### `RunCapabilities`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `canKill` | `boolean` | no |  |
| `canPause` | `boolean` | no |  |
| `canResume` | `boolean` | no |  |
| `canStart` | `boolean` | no |  |

### `RunCapabilitiesResponse`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `can_kill` | `boolean` | yes |  |
| `can_pause` | `boolean` | yes |  |
| `can_resume` | `boolean` | yes |  |
| `can_start` | `boolean` | yes |  |

### `RunEvent`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `artifactWritten` | [`ArtifactWrittenEvent`](#artifactwrittenevent) | no |  |
| `attemptStatus` | [`AttemptStatusEvent`](#attemptstatusevent) | no |  |
| `createdAt` | `string` (date-time) | no |  |
| `display` | [`RunEventDisplay`](#runeventdisplay) | no |  |
| `eventId` | `string` (uint64) | no |  |
| `eventName` | `string` | no |  |
| `executionAttemptId` | `string` | no |  |
| `gate` | [`GateEvent`](#gateevent) | no |  |
| `log` | [`LogEvent`](#logevent) | no |  |
| `metric` | [`MetricEvent`](#metricevent) | no |  |
| `nodeId` | `string` | no |  |
| `nodesHeld` | [`NodesHeldEvent`](#nodesheldevent) | no |  |
| `nodesReleased` | [`NodesReleasedEvent`](#nodesreleasedevent) | no |  |
| `placementQueueDepth` | [`PlacementQueueDepthEvent`](#placementqueuedepthevent) | no |  |
| `progress` | [`ProgressEvent`](#progressevent) | no |  |
| `runId` | `string` | no |  |
| `runSequence` | `string` (uint64) | no |  |
| `runStatus` | [`RunStatusEvent`](#runstatusevent) | no |  |

### `RunEventDisplay`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `category` | `string` | no |  |
| `detail` | `string` | no |  |
| `severity` | [`RunEventDisplaySeverity`](#runeventdisplayseverity) | no |  |
| `summary` | `string` | no |  |

### `RunEventDisplaySeverity`

Schema: `"RUN_EVENT_DISPLAY_SEVERITY_UNSPECIFIED"` \| `"RUN_EVENT_DISPLAY_SEVERITY_DEBUG"` \| `"RUN_EVENT_DISPLAY_SEVERITY_INFO"` \| `"RUN_EVENT_DISPLAY_SEVERITY_SUCCESS"` \| `"RUN_EVENT_DISPLAY_SEVERITY_WARNING"` \| `"RUN_EVENT_DISPLAY_SEVERITY_ERROR"`

### `RunEventQueryDirection`

Schema: `"forward"` \| `"backward"`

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

### `RunOverlay`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `gates` | array<[`Gate`](#gate)> | no |  |
| `runId` | `string` | no |  |

### `RunPlacementSummaryResponse`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `compute_endpoint_name` | `string` \| `null` | no |  |
| `compute_pool_name` | `string` \| `null` | no |  |
| `execution_backend` | `string` \| `null` | no |  |
| `mixed` | `boolean` | yes |  |

### `RunStatus`

Schema: `"RUN_STATUS_UNSPECIFIED"` \| `"RUN_STATUS_PREPARING"` \| `"RUN_STATUS_CREATED"` \| `"RUN_STATUS_RUNNING"` \| `"RUN_STATUS_PAUSED"` \| `"RUN_STATUS_KILLING"` \| `"RUN_STATUS_SUCCEEDED"` \| `"RUN_STATUS_FAILED"` \| `"RUN_STATUS_KILLED"`

### `RunStatusEvent`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `capabilities` | [`RunCapabilities`](#runcapabilities) | no |  |
| `heldNodeIds` | array<`string`> | no |  |
| `isTerminal` | `boolean` | no |  |
| `message` | `string` | no |  |
| `pauseGate` | [`PauseGateRef`](#pausegateref) | no |  |
| `pauseInputSchemaJson` | `string` | no |  |
| `pauseReviewId` | `string` | no |  |
| `status` | [`RunStatus`](#runstatus) | no |  |

### `RunStatusPredicate`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `any` | [`AnyStatus`](#anystatus) | no |  |
| `status` | [`RunStatus`](#runstatus) | no |  |

### `SaveNote`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `body` | `string` | yes |  |
| `namespace` | `string` | no |  |
| `note_id` | `string` \| `null` | no |  |
| `title` | `string` | yes |  |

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

### `Session`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `authoringComputePoolId` | `string` | no |  |
| `authoringPoolVersion` | `integer` (int32) | no |  |
| `id` | `string` | no |  |
| `repos` | array<[`SessionRepo`](#sessionrepo)> | no |  |
| `title` | `string` | no |  |

### `SessionActivityStatus`

Schema: `"SESSION_ACTIVITY_STATUS_UNSPECIFIED"` \| `"SESSION_ACTIVITY_STATUS_IDLE"` \| `"SESSION_ACTIVITY_STATUS_PROCESSING"` \| `"SESSION_ACTIVITY_STATUS_ERROR"` \| `"SESSION_ACTIVITY_STATUS_ARCHIVED"` \| `"SESSION_ACTIVITY_STATUS_WAITING"`

### `SessionRepo`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `authoring` | [`SessionRepoAuthoringProjection`](#sessionrepoauthoringprojection) | no |  |
| `branchName` | `string` | no |  |
| `id` | `string` | no |  |
| `position` | `integer` (uint32) | no |  |
| `repo` | [`Repo`](#repo) | no |  |
| `seedBranchName` | `string` | no |  |
| `selectionVersion` | `string` (uint64) | no |  |

### `SessionRepoAuthoringProjection`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `dirty` | `boolean` | no |  |
| `headSha` | `string` | no |  |
| `preparationFailure` | [`Failure`](#failure) | no |  |
| `state` | [`SessionRepoAuthoringState`](#sessionrepoauthoringstate) | no |  |

### `SessionRepoAuthoringState`

Schema: `"SESSION_REPO_AUTHORING_STATE_UNSPECIFIED"` \| `"SESSION_REPO_AUTHORING_STATE_UNKNOWN"` \| `"SESSION_REPO_AUTHORING_STATE_AVAILABLE"` \| `"SESSION_REPO_AUTHORING_STATE_UNAVAILABLE"`

### `SessionSummary`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `activeRuntime` | [`ActiveRuntime`](#activeruntime) | no |  |
| `canUseSession` | `boolean` | no |  |
| `createdAt` | `string` (date-time) | no |  |
| `createdByUserId` | `string` | no |  |
| `lastActivity` | `string` (date-time) | no |  |
| `openAgentId` | `string` | no |  |
| `pendingDirectiveCount` | `integer` (uint32) | no |  |
| `session` | [`Session`](#session) | no |  |
| `status` | [`SessionActivityStatus`](#sessionactivitystatus) | no |  |

### `SetGateBudgetRequest`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `budget` | [`GateBudget`](#gatebudget) | yes |  |
| `idempotency_key` | `string` | yes |  |

### `StartGateAction`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `runs` | [`GateRunTargets`](#gateruntargets) | no |  |

### `TeamConnectionsResponse`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `connections` | array<[`ConnectionProjection`](#connectionprojection)> | yes |  |

### `TeamModelsResponse`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `models` | array<[`CatalogModel`](#catalogmodel)> | yes |  |

### `ThinkingChoice`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `budgetTokens` | `integer` (uint32) | no |  |
| `effort` | `string` | no |  |

### `UnavailableReason`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `code` | `string` | yes |  |
| `detail` | `string` | yes |  |
| `required_action` | `string` \| `null` | no |  |
| `short_label` | `string` | yes |  |

### `UnlimitedGateBudget`

Schema: `object`

### `UpdateConnectionRoutesBody`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `routes` | array<[`ConnectionRouteInput`](#connectionrouteinput)> | yes |  |

### `UpdateModelBody`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `auto_compact_input_tokens` | `integer` (int64) | yes |  |
| `context_window_tokens` | `integer` (int64) | yes |  |
| `description` | `string` \| `null` | no |  |
| `label` | `string` | yes |  |

### `UpdatedCatalogModel`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `auto_compact_input_tokens` | `integer` (int64) | yes |  |
| `context_window_tokens` | `integer` (int64) | yes |  |
| `description` | `string` \| `null` | no |  |
| `id` | `string` (uuid) | yes |  |
| `label` | `string` | yes |  |
| `model_key` | `string` | yes |  |
| `name` | `string` | yes |  |
| `provenance` | `string` | yes |  |
| `scope` | `string` | yes |  |

### `Value`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `artifactRef` | [`ArtifactRef`](#artifactref) | no |  |
| `blobRef` | [`BlobRef`](#blobref) | no |  |
| `boolValue` | `boolean` | no |  |
| `encodedValue` | [`EncodedValue`](#encodedvalue) | no |  |
| `floatValue` | `number` | no |  |
| `inlineBytes` | [`InlineBytes`](#inlinebytes) | no |  |
| `integerDecimal` | `string` | no |  |
| `listRef` | [`ListRef`](#listref) | no |  |
| `listValue` | [`ListValue`](#listvalue) | no |  |
| `nullValue` | [`NullValue`](#nullvalue) | no |  |
| `objectValue` | [`ObjectValue`](#objectvalue) | no |  |
| `stringValue` | `string` | no |  |

### `WakeAgentMode`

Schema: `"WAKE_AGENT_MODE_UNSPECIFIED"` \| `"WAKE_AGENT_MODE_EXACT"` \| `"WAKE_AGENT_MODE_NEW_ONCE"` \| `"WAKE_AGENT_MODE_NEW_EACH"`

### `WakeGateAction`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `agentId` | `string` | no |  |
| `agentMode` | [`WakeAgentMode`](#wakeagentmode) | no |  |
| `approvalMode` | [`AgentApprovalMode`](#agentapprovalmode) | no |  |
| `authority` | [`AgentAuthority`](#agentauthority) | no |  |
| `context` | `string` | no |  |
| `memoryNamespaces` | [`MemoryNamespaces`](#memorynamespaces) | no |  |
| `modelSelector` | [`WakeModelSelector`](#wakemodelselector) | no |  |

### `WakeModelSelector`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `connectionName` | `string` | no |  |
| `modelKey` | `string` | no |  |

### `WebhookGateAction`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `secretRef` | `string` | no |  |
| `url` | `string` | no |  |

### `WhoamiResponse`

**Authenticated human user session.**

Schema: `object`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `kind` | `string` | yes | Always `"human_user"`. |
| `user_id` | `string` (uuid) | yes | Authenticated user ID. |

**Authenticated Team or Lab API key.**

Schema: `object`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `credential_id` | `string` (uuid) | yes | API credential ID. |
| `kind` | `string` | yes | Credential kind (`"team_api_key"` or `"lab_api_key"`). |
| `lab_id` | `string` \| `null` | no | Bound lab ID (present for Lab API keys; `null` for Team API keys). |
| `lab_role_name` | `string` \| `null` | no | Effective lab role name, when present. |
| `name` | `string` | yes | Display name of the API key. |
| `team_id` | `string` (uuid) | yes | Owning team ID. |
| `team_role_name` | `string` \| `null` | no | Effective team role name, when present. |

### `WorkspaceDaemonSummary`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `compute_endpoint_id` | `string` (uuid) | yes |  |
| `compute_pool_id` | `string` (uuid) | yes |  |
| `connection_generation` | `integer` (int64) | yes |  |
| `current_branch` | `string` \| `null` | no |  |
| `is_active_host` | `boolean` | yes |  |
| `is_dirty` | `boolean` | yes |  |
| `is_preferred_host` | `boolean` | yes |  |
| `is_selected_surface` | `boolean` | yes |  |
| `last_commit_sha` | `string` \| `null` | no |  |
| `local_path` | `string` | yes |  |
| `machine_id` | `string` | yes |  |
| `name` | `string` | yes |  |

### `WorkspaceListResponse`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `total` | `integer` (uint) | yes |  |
| `workspaces` | array<[`WorkspaceSummary`](#workspacesummary)> | yes |  |

### `WorkspaceReadiness`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `has_active_host` | `boolean` | yes |  |
| `status_label` | `string` | yes |  |

### `WorkspaceStatusResponse`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `current_branch` | `string` \| `null` | no |  |
| `dirty` | `boolean` | yes |  |
| `last_seen_at` | `string` \| `null` | no |  |
| `sha` | `string` \| `null` | no |  |
| `status` | `string` | yes |  |

### `WorkspaceSummary`

Preserve the workspace REST envelope while deriving it only from repository mounts. There is deliberately no selected/preferred authoring surface.

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `connected_daemon_count` | `integer` (uint) | yes |  |
| `connected_daemons` | array<[`WorkspaceDaemonSummary`](#workspacedaemonsummary)> | yes |  |
| `created_at` | `string` | yes |  |
| `current_branch` | `string` \| `null` | no |  |
| `id` | `string` (uuid) | yes |  |
| `is_dirty` | `boolean` | yes |  |
| `last_commit_sha` | `string` \| `null` | no |  |
| `last_seen_at` | `string` \| `null` | no |  |
| `name` | `string` | yes |  |
| `readiness` | [`WorkspaceReadiness`](#workspacereadiness) | yes |  |
| `repo_id` | `string` \| `null` | no |  |
| `repo_url` | `string` \| `null` | no |  |
| `status` | `string` | yes |  |
