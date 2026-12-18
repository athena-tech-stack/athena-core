# Sessions

<!-- Generated from packages/athena-core-control/catalog/http_api/openapi.json. Do not edit. -->

## Endpoints

| Method | Path | Summary |
| --- | --- | --- |
| `GET` | `/api/v1/labs/{lab_id}/sessions` | List sessions in a lab |
| `GET` | `/api/v1/labs/{lab_id}/sessions/{session_id}` | Get a session by ID |
| `GET` | `/api/v1/labs/{lab_id}/sessions/{session_id}/agents` | List agents in a session |
| `GET` | `/api/v1/labs/{lab_id}/sessions/{session_id}/agents/{agent_id}` | Get an agent in a session |

## `GET /api/v1/labs/{lab_id}/sessions`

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

## `GET /api/v1/labs/{lab_id}/sessions/{session_id}`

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

## `GET /api/v1/labs/{lab_id}/sessions/{session_id}/agents`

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

## `GET /api/v1/labs/{lab_id}/sessions/{session_id}/agents/{agent_id}`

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

### `ApiErrorEnvelope`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `code` | `string` | yes | Machine-readable failure classification (e.g. `invalid_argument`, `unauthenticated`, `permission_denied`, `not_found`). |
| `detail` | `string` | yes | Human-readable error message. |
| `retryable` | `boolean` | yes | Whether retrying the request may succeed. |

### `ArtifactRef`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `artifactId` | `string` | no |  |
| `content` | [`BlobRef`](#blobref) | no |  |
| `externalUri` | `string` | no |  |
| `name` | `string` | no |  |

### `BlobRef`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `blobId` | `string` | no |  |
| `codec` | `string` | no |  |
| `contentDigest` | `string` | no |  |
| `mediaType` | `string` | no |  |
| `sizeBytes` | `string` (uint64) | no |  |

### `BuiltInLabRole`

Schema: `"BUILT_IN_LAB_ROLE_UNSPECIFIED"` \| `"BUILT_IN_LAB_ROLE_ADMIN"` \| `"BUILT_IN_LAB_ROLE_EDITOR"` \| `"BUILT_IN_LAB_ROLE_VIEWER"`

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

### `EncodedValue`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `blob` | [`BlobRef`](#blobref) | no |  |
| `codec` | `string` | no |  |
| `inlineBytes` | `string` (byte) | no |  |
| `mediaType` | `string` | no |  |
| `schemaUri` | `string` | no |  |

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

### `InlineBytes`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `data` | `string` (byte) | no |  |
| `mediaType` | `string` | no |  |

### `ListRef`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `executionOutputId` | `string` | no |  |
| `itemCount` | `string` (uint64) | no |  |

### `ListValue`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `items` | array<[`Value`](#value)> | no |  |

### `MemoryNamespaces`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `names` | array<`string`> | no |  |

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

### `PendingRequestState`

Schema: `"PENDING_REQUEST_STATE_UNSPECIFIED"` \| `"PENDING_REQUEST_STATE_PENDING"` \| `"PENDING_REQUEST_STATE_RESPONSE_QUEUED"` \| `"PENDING_REQUEST_STATE_RESOLVED"` \| `"PENDING_REQUEST_STATE_CANCELLED"`

### `Repo`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `canonicalRef` | `string` | no |  |
| `name` | `string` | no |  |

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

### `ThinkingChoice`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `budgetTokens` | `integer` (uint32) | no |  |
| `effort` | `string` | no |  |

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
