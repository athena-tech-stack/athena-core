# Labs

<!-- Generated from packages/athena-core-control/catalog/http_api/openapi.json. Do not edit. -->

## Endpoints

| Method | Path | Summary |
| --- | --- | --- |
| `GET` | `/api/v1/labs` | List visible labs |
| `POST` | `/api/v1/labs` | Create a lab |
| `GET` | `/api/v1/labs/{lab_id}` | Get a lab by ID |
| `PATCH` | `/api/v1/labs/{lab_id}` | Update a lab |
| `DELETE` | `/api/v1/labs/{lab_id}` | Delete a lab |
| `GET` | `/api/v1/teams/{team_id}/labs` | List labs in a team |
| `POST` | `/api/v1/teams/{team_id}/labs` | Create a lab in a specific team |

## `GET /api/v1/labs`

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

## `POST /api/v1/labs`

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

## `GET /api/v1/labs/{lab_id}`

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

## `PATCH /api/v1/labs/{lab_id}`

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

## `DELETE /api/v1/labs/{lab_id}`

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

## `GET /api/v1/teams/{team_id}/labs`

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

## `POST /api/v1/teams/{team_id}/labs`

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

## Schemas

### `ApiErrorEnvelope`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `code` | `string` | yes | Machine-readable failure classification (e.g. `invalid_argument`, `unauthenticated`, `permission_denied`, `not_found`). |
| `detail` | `string` | yes | Human-readable error message. |
| `retryable` | `boolean` | yes | Whether retrying the request may succeed. |

### `CreateLabRequest`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `description` | `string` \| `null` | no | Optional human-readable description. |
| `name` | `string` | yes | Display name for the new lab (must be non-empty). |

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

### `LabListResponse`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `labs` | array<[`LabSummary`](#labsummary)> | yes |  |
| `total` | `integer` (uint) | yes |  |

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
