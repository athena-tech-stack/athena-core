# Credentials

<!-- Generated from packages/athena-core-control/catalog/http_api/openapi.json. Do not edit. -->

## Endpoints

| Method | Path | Summary |
| --- | --- | --- |
| `GET` | `/api/v1/labs/{lab_id}/audit-log` | List lab credential audit log |
| `GET` | `/api/v1/labs/{lab_id}/credentials` | List lab credentials |
| `POST` | `/api/v1/labs/{lab_id}/credentials/providers` | Create a lab provider credential |
| `POST` | `/api/v1/labs/{lab_id}/credentials/secrets` | Create a lab secret |
| `GET` | `/api/v1/labs/{lab_id}/credentials/{credential_id}` | Get a lab credential |
| `PATCH` | `/api/v1/labs/{lab_id}/credentials/{credential_id}` | Update a lab credential |
| `DELETE` | `/api/v1/labs/{lab_id}/credentials/{credential_id}` | Delete a lab credential |

## `GET /api/v1/labs/{lab_id}/audit-log`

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

## `GET /api/v1/labs/{lab_id}/credentials`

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

## `POST /api/v1/labs/{lab_id}/credentials/providers`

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

## `POST /api/v1/labs/{lab_id}/credentials/secrets`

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

## `GET /api/v1/labs/{lab_id}/credentials/{credential_id}`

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

## `PATCH /api/v1/labs/{lab_id}/credentials/{credential_id}`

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

## `DELETE /api/v1/labs/{lab_id}/credentials/{credential_id}`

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

## Schemas

### `ApiErrorEnvelope`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `code` | `string` | yes | Machine-readable failure classification (e.g. `invalid_argument`, `unauthenticated`, `permission_denied`, `not_found`). |
| `detail` | `string` | yes | Human-readable error message. |
| `retryable` | `boolean` | yes | Whether retrying the request may succeed. |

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
