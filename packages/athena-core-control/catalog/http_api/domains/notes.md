# Notes

<!-- Generated from packages/athena-core-control/catalog/http_api/openapi.json. Do not edit. -->

## Endpoints

| Method | Path | Summary |
| --- | --- | --- |
| `POST` | `/api/v1/labs/{lab_id}/notes/delete` | Delete a lab note |
| `POST` | `/api/v1/labs/{lab_id}/notes/get` | Get a lab note |
| `POST` | `/api/v1/labs/{lab_id}/notes/graph` | Query the lab note reference graph |
| `POST` | `/api/v1/labs/{lab_id}/notes/history` | List note revision history |
| `POST` | `/api/v1/labs/{lab_id}/notes/list` | List lab notes |
| `GET` | `/api/v1/labs/{lab_id}/notes/memory-access` | Get agent memory access setting |
| `PUT` | `/api/v1/labs/{lab_id}/notes/memory-access` | Update agent memory access setting |
| `GET` | `/api/v1/labs/{lab_id}/notes/namespaces` | List note namespaces in a lab |
| `POST` | `/api/v1/labs/{lab_id}/notes/save` | Create or update a lab note |

## `POST /api/v1/labs/{lab_id}/notes/delete`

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

## `POST /api/v1/labs/{lab_id}/notes/get`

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

## `POST /api/v1/labs/{lab_id}/notes/graph`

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

## `POST /api/v1/labs/{lab_id}/notes/history`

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

## `POST /api/v1/labs/{lab_id}/notes/list`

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

## `GET /api/v1/labs/{lab_id}/notes/memory-access`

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

## `PUT /api/v1/labs/{lab_id}/notes/memory-access`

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

## `GET /api/v1/labs/{lab_id}/notes/namespaces`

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

## `POST /api/v1/labs/{lab_id}/notes/save`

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

## Schemas

### `ApiErrorEnvelope`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `code` | `string` | yes | Machine-readable failure classification (e.g. `invalid_argument`, `unauthenticated`, `permission_denied`, `not_found`). |
| `detail` | `string` | yes | Human-readable error message. |
| `retryable` | `boolean` | yes | Whether retrying the request may succeed. |

### `Delete`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `note_id` | `string` (uuid) | yes |  |

### `DeleteNoteResponse`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `deleted` | `boolean` | yes |  |
| `note_id` | `string` (uuid) | yes |  |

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

### `MemoryAccess`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `memory_access_disabled` | `boolean` | yes |  |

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

### `ReferenceTarget`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `id` | `string` (uuid) | yes |  |
| `type` | [`ReferenceType`](#referencetype) | yes |  |

### `ReferenceType`

Schema: `"note"` \| `"session"` \| `"agent"` \| `"run"` \| `"artifact"` \| `"gate"` \| `"inspector"`

### `SaveNote`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `body` | `string` | yes |  |
| `namespace` | `string` | no |  |
| `note_id` | `string` \| `null` | no |  |
| `title` | `string` | yes |  |
