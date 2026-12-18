# Gates

<!-- Generated from packages/athena-core-control/catalog/http_api/openapi.json. Do not edit. -->

## Endpoints

| Method | Path | Summary |
| --- | --- | --- |
| `GET` | `/api/v1/runs/{run_id}/overlay` | Get run overlay and gates |
| `GET` | `/api/v1/runs/{run_id}/overlay/gates` | List gates on a run |
| `POST` | `/api/v1/runs/{run_id}/overlay/gates` | Create a gate on a run |
| `GET` | `/api/v1/runs/{run_id}/overlay/gates/{gate_id}` | Get a run gate |
| `DELETE` | `/api/v1/runs/{run_id}/overlay/gates/{gate_id}` | Retire a run gate |
| `PUT` | `/api/v1/runs/{run_id}/overlay/gates/{gate_id}/budget` | Update a gate firing budget |
| `GET` | `/api/v1/runs/{run_id}/overlay/gates/{gate_id}/firings` | List gate firing history |
| `GET` | `/api/v1/runs/{run_id}/overlay/gates/{gate_id}/inspect` | Inspect a run gate |

## `GET /api/v1/runs/{run_id}/overlay`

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

## `GET /api/v1/runs/{run_id}/overlay/gates`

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

## `POST /api/v1/runs/{run_id}/overlay/gates`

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

## `GET /api/v1/runs/{run_id}/overlay/gates/{gate_id}`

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

## `DELETE /api/v1/runs/{run_id}/overlay/gates/{gate_id}`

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

## `PUT /api/v1/runs/{run_id}/overlay/gates/{gate_id}/budget`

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

## `GET /api/v1/runs/{run_id}/overlay/gates/{gate_id}/firings`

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

## `GET /api/v1/runs/{run_id}/overlay/gates/{gate_id}/inspect`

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

## Schemas

### `AgentApprovalMode`

Schema: `"AGENT_APPROVAL_MODE_UNSPECIFIED"` \| `"AGENT_APPROVAL_MODE_ASK"` \| `"AGENT_APPROVAL_MODE_SKIP"` \| `"AGENT_APPROVAL_MODE_EDITS"`

### `AgentAuthority`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `builtInRole` | [`BuiltInLabRole`](#builtinlabrole) | no |  |
| `customRoleId` | `string` | no |  |
| `owner` | [`AgentOwnerAuthority`](#agentownerauthority) | no |  |

### `AgentOwnerAuthority`

Schema: `object`

### `AnyStatus`

Schema: `object`

### `ApiErrorEnvelope`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `code` | `string` | yes | Machine-readable failure classification (e.g. `invalid_argument`, `unauthenticated`, `permission_denied`, `not_found`). |
| `detail` | `string` | yes | Human-readable error message. |
| `retryable` | `boolean` | yes | Whether retrying the request may succeed. |

### `ArtifactWrittenEvent`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `artifactId` | `string` | no |  |
| `tags` | array<`string`> | no |  |

### `AttemptOutput`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `executionOutputId` | `string` | no |  |
| `outputName` | `string` | no |  |
| `valueKind` | [`OutputValueKind`](#outputvaluekind) | no |  |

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

### `BackendDepth`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `backend` | [`ExecutionBackend`](#executionbackend) | no |  |
| `depth` | `integer` (uint32) | no |  |

### `BlockRef`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `blockKey` | `string` | no |  |
| `repoUrl` | `string` | no |  |

### `BuiltInLabRole`

Schema: `"BUILT_IN_LAB_ROLE_UNSPECIFIED"` \| `"BUILT_IN_LAB_ROLE_ADMIN"` \| `"BUILT_IN_LAB_ROLE_EDITOR"` \| `"BUILT_IN_LAB_ROLE_VIEWER"`

### `CompoundOperator`

Schema: `"COMPOUND_OPERATOR_UNSPECIFIED"` \| `"COMPOUND_OPERATOR_AND"` \| `"COMPOUND_OPERATOR_OR"`

### `CompoundPredicate`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `operator` | [`CompoundOperator`](#compoundoperator) | no |  |
| `predicates` | array<[`GatePredicate`](#gatepredicate)> | no |  |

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

### `ExecutionBackend`

Schema: `"process"` \| `"docker"` \| `"kubernetes"`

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

### `HoldGateAction`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `block` | [`BlockRef`](#blockref) | no |  |
| `node` | `string` | no |  |
| `runs` | [`GateRunTargets`](#gateruntargets) | no |  |

### `KillGateAction`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `block` | [`BlockRef`](#blockref) | no |  |
| `node` | `string` | no |  |
| `run` | [`KillRun`](#killrun) | no |  |
| `runs` | [`GateRunTargets`](#gateruntargets) | no |  |

### `KillRun`

Schema: `object`

### `LogEvent`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `level` | [`LogLevel`](#loglevel) | no |  |
| `message` | `string` | no |  |
| `source` | `string` | no |  |
| `traceback` | `string` | no |  |

### `LogLevel`

Schema: `"LOG_LEVEL_UNSPECIFIED"` \| `"LOG_LEVEL_DEBUG"` \| `"LOG_LEVEL_INFO"` \| `"LOG_LEVEL_WARNING"` \| `"LOG_LEVEL_ERROR"`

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

### `MetricReducer`

Schema: `"METRIC_REDUCER_UNSPECIFIED"` \| `"METRIC_REDUCER_SLOPE"` \| `"METRIC_REDUCER_MEAN"` \| `"METRIC_REDUCER_MIN"` \| `"METRIC_REDUCER_MAX"` \| `"METRIC_REDUCER_STANDARD_DEVIATION"`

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

### `ResumeGateAction`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `runs` | [`GateRunTargets`](#gateruntargets) | no |  |

### `RetireGateRequest`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `idempotency_key` | `string` | yes |  |

### `RunCapabilities`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `canKill` | `boolean` | no |  |
| `canPause` | `boolean` | no |  |
| `canResume` | `boolean` | no |  |
| `canStart` | `boolean` | no |  |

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

### `RunOverlay`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `gates` | array<[`Gate`](#gate)> | no |  |
| `runId` | `string` | no |  |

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

### `SetGateBudgetRequest`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `budget` | [`GateBudget`](#gatebudget) | yes |  |
| `idempotency_key` | `string` | yes |  |

### `StartGateAction`

| Field | Type | Required | Description |
| --- | --- | --- | --- |
| `runs` | [`GateRunTargets`](#gateruntargets) | no |  |

### `UnlimitedGateBudget`

Schema: `object`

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
