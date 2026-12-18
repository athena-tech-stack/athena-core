# Identity

<!-- Generated from packages/athena-core-control/catalog/http_api/openapi.json. Do not edit. -->

## Endpoints

| Method | Path | Summary |
| --- | --- | --- |
| `GET` | `/api/v1/whoami` | Inspect the authenticated caller |

## `GET /api/v1/whoami`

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

## Schemas

### `ApiErrorEnvelope`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `code` | `string` | yes | Machine-readable failure classification (e.g. `invalid_argument`, `unauthenticated`, `permission_denied`, `not_found`). |
| `detail` | `string` | yes | Human-readable error message. |
| `retryable` | `boolean` | yes | Whether retrying the request may succeed. |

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
