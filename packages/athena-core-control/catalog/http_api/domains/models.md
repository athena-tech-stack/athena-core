# Models

<!-- Generated from packages/athena-core-control/catalog/http_api/openapi.json. Do not edit. -->

## Endpoints

| Method | Path | Summary |
| --- | --- | --- |
| `GET` | `/api/v1/labs/{lab_id}/model-routes` | List available model routes for a lab |
| `GET` | `/api/v1/teams/{team_id}/inference-connections` | List team inference connections |
| `POST` | `/api/v1/teams/{team_id}/inference-connections` | Create a team inference connection |
| `DELETE` | `/api/v1/teams/{team_id}/inference-connections/{connection_id}` | Disable a team inference connection |
| `PUT` | `/api/v1/teams/{team_id}/inference-connections/{connection_id}/routes` | Update routes on a team inference connection |
| `GET` | `/api/v1/teams/{team_id}/models` | List models in a team catalog |
| `POST` | `/api/v1/teams/{team_id}/models` | Create a custom team model |
| `PATCH` | `/api/v1/teams/{team_id}/models/{model_id}` | Update a custom team model |
| `DELETE` | `/api/v1/teams/{team_id}/models/{model_id}` | Disable a custom team model |

## `GET /api/v1/labs/{lab_id}/model-routes`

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

## `GET /api/v1/teams/{team_id}/inference-connections`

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

## `POST /api/v1/teams/{team_id}/inference-connections`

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

## `DELETE /api/v1/teams/{team_id}/inference-connections/{connection_id}`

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

## `PUT /api/v1/teams/{team_id}/inference-connections/{connection_id}/routes`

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

## `GET /api/v1/teams/{team_id}/models`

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

## `POST /api/v1/teams/{team_id}/models`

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

## `PATCH /api/v1/teams/{team_id}/models/{model_id}`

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

## `DELETE /api/v1/teams/{team_id}/models/{model_id}`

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

## Schemas

### `ApiErrorEnvelope`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `code` | `string` | yes | Machine-readable failure classification (e.g. `invalid_argument`, `unauthenticated`, `permission_denied`, `not_found`). |
| `detail` | `string` | yes | Human-readable error message. |
| `retryable` | `boolean` | yes | Whether retrying the request may succeed. |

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

### `CreateModelBody`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `auto_compact_input_tokens` | `integer` (int64) | yes |  |
| `context_window_tokens` | `integer` (int64) | yes |  |
| `description` | `string` \| `null` | no |  |
| `label` | `string` | yes |  |
| `model_key` | `string` | yes |  |

### `LabModelRoutesResponse`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `default_route_id` | `string` \| `null` | no |  |
| `effective_default_route_id` | `string` \| `null` | no |  |
| `routes` | array<[`RouteProjection`](#routeprojection)> | yes |  |
| `unrouted_models` | array<[`RouteModel`](#routemodel)> | yes |  |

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
