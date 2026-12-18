# Workspaces

<!-- Generated from packages/athena-core-control/catalog/http_api/openapi.json. Do not edit. -->

## Endpoints

| Method | Path | Summary |
| --- | --- | --- |
| `GET` | `/api/v1/workspaces` | List workspaces in a lab |
| `GET` | `/api/v1/workspaces/{workspace_id}` | Get a workspace by ID |
| `GET` | `/api/v1/workspaces/{workspace_id}/status` | Get live workspace status |

## `GET /api/v1/workspaces`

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

## `GET /api/v1/workspaces/{workspace_id}`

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

## `GET /api/v1/workspaces/{workspace_id}/status`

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

### `ApiErrorEnvelope`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `code` | `string` | yes | Machine-readable failure classification (e.g. `invalid_argument`, `unauthenticated`, `permission_denied`, `not_found`). |
| `detail` | `string` | yes | Human-readable error message. |
| `retryable` | `boolean` | yes | Whether retrying the request may succeed. |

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
