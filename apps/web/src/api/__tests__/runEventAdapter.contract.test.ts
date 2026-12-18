import {
  AgentApprovalMode,
  BuiltInLabRole,
} from '@/api/generated/proto/athena/common/v1/permissions_pb'
import { FailureKind, FailureCertainty } from '@/api/generated/proto/athena/common/v1/errors_pb'
import { create, type MessageInitShape } from '@bufbuild/protobuf'
import { timestampFromDate } from '@bufbuild/protobuf/wkt'
import { describe, expect, it } from 'vitest'

import {
  AttemptStatus,
  ExecutionBackend,
} from '@/api/generated/proto/athena/execution/v1/attempt_pb'
import { OutputResolutionOrigin } from '@/api/generated/proto/athena/execution/v1/output_pb'
import {
  GateActionStatus,
  GateEventSchema,
  LogLevel,
  OutputValueKind,
  RunEventDisplaySeverity,
  RunEventSchema,
  RunEventType,
} from '@/api/generated/proto/athena/run/v1/event_pb'
import {
  GateActionKind,
  GateSource,
  WakeAgentMode,
} from '@/api/generated/proto/athena/run/v1/profile_pb'
import { RunStatus } from '@/api/generated/proto/athena/run/v1/run_pb'
import { GrpcWebError } from '@/api/grpcWeb'
import {
  ALL_RUN_EVENT_TYPES,
  eventTypeFilter,
  runEvent,
} from '@/api/runEventAdapter'

type RunEventInit = MessageInitShape<typeof RunEventSchema>
type RunEventPayload = NonNullable<RunEventInit['payload']>

function gatePayload(change: MessageInitShape<typeof GateEventSchema>['change']): RunEventPayload {
  return { case: 'gate', value: { change } }
}

function baseEvent(): Omit<RunEventInit, 'payload'> {
  return {
    eventId: 99n,
    runId: 'run-1',
    runSequence: 12n,
    executionAttemptId: 'attempt-1',
    nodeId: 'node-1',
    eventName: 'loss',
    createdAt: timestampFromDate(new Date('2026-08-25T10:11:12.345Z')),
    display: {
      category: 'execution',
      severity: RunEventDisplaySeverity.INFO,
      summary: 'An event occurred',
      detail: 'Exact server-owned detail',
    },
  }
}

function adapt(
  payload: RunEventPayload,
  overrides: Partial<Omit<RunEventInit, 'payload'>> = {},
) {
  return runEvent(create(RunEventSchema, {
    ...baseEvent(),
    ...overrides,
    payload,
  }))
}

function expectInvalid(call: () => unknown, message: string) {
  expect(call).toThrowError(GrpcWebError)
  expect(call).toThrowError(message)
}

describe('runEventAdapter canonical projections', () => {
  it('maps the complete governed event filter vocabulary', () => {
    const filters = [
      ['metric', RunEventType.METRIC],
      ['progress', RunEventType.PROGRESS],
      ['artifact_written', RunEventType.ARTIFACT_WRITTEN],
      ['attempt_status', RunEventType.ATTEMPT_STATUS],
      ['run_status', RunEventType.RUN_STATUS],
      ['log', RunEventType.LOG],
      ['gate', RunEventType.GATE],
      ['placement_queue_depth', RunEventType.PLACEMENT_QUEUE_DEPTH],
      ['nodes_held', RunEventType.NODES_HELD],
      ['nodes_released', RunEventType.NODES_RELEASED],
    ] as const

    expect(filters.map(([filter]) => eventTypeFilter(filter))).toEqual(
      filters.map(([, eventType]) => eventType),
    )
    expect(ALL_RUN_EVENT_TYPES).toEqual(filters.map(([, eventType]) => eventType))
    expectInvalid(
      () => eventTypeFilter('custom'),
      'Unsupported Run event filter custom',
    )
  })

  it.each([
    [RunEventDisplaySeverity.DEBUG, 'debug'],
    [RunEventDisplaySeverity.INFO, 'info'],
    [RunEventDisplaySeverity.SUCCESS, 'success'],
    [RunEventDisplaySeverity.WARNING, 'warning'],
    [RunEventDisplaySeverity.ERROR, 'error'],
  ] as const)('projects display severity %s as %s', (severity, expected) => {
    const event = adapt(
      gatePayload({ case: 'error', value: { triggerEventId: 7n, failure: { kind: FailureKind.INTERNAL, code: "gate_evaluation_failed", message: "Invalid gate graph", certainty: FailureCertainty.KNOWN } } }),
      { display: { category: 'gate', severity, summary: 'summary' } },
    )

    expect(event).toMatchObject({
      id: '99',
      run_id: 'run-1',
      run_sequence: '12',
      execution_attempt_id: 'attempt-1',
      node_id: 'node-1',
      event_name: 'loss',
      created_at: '2026-08-25T10:11:12.345000Z',
      display: { category: 'gate', severity: expected, summary: 'summary', detail: null },
    })
  })

  it('rejects retired gate filters and missing gate changes', () => {
    for (const old of ['gate_fired', 'gate_created', 'gate_budget_set', 'gate_retired', 'gate_error']) {
      expectInvalid(() => eventTypeFilter(old), `Unsupported Run event filter ${old}`)
    }
    expectInvalid(
      () => adapt(gatePayload({ case: undefined })),
      'Canonical gate event contains an unspecified change',
    )
    expectInvalid(
      () => adapt(gatePayload({ case: 'error', value: { triggerEventId: 7n } })),
      'Canonical gate error omitted a valid failure',
    )
  })

  it('projects metric values and optional steps', () => {
    const event = adapt({
      case: 'metric',
      value: { value: 0.25, step: 4 },
    })
    expect(event.event_type).toBe('metric')
    expect(event.payload).toEqual({ value: 0.25, step: 4 })
    expect(adapt({ case: 'metric', value: { value: 1 } }).payload)
      .toEqual({ value: 1, step: null })
  })

  it('projects bounded progress and artifact metadata', () => {
    expect(adapt({
      case: 'progress',
      value: { current: 4n, total: 10n, message: 'four complete' },
    })).toMatchObject({
      event_type: 'progress',
      payload: { current: 4, total: 10, message: 'four complete' },
    })

    expect(adapt({
      case: 'artifactWritten',
      value: { artifactId: 'artifact-1', tags: ['model', 'best'] },
    })).toMatchObject({
      event_type: 'artifact_written',
      payload: { artifact_id: 'artifact-1', tags: ['model', 'best'] },
    })
  })

  it.each([
    [AttemptStatus.PENDING, 'pending'],
    [AttemptStatus.PENDING_PLACEMENT, 'pending_placement'],
    [AttemptStatus.CONTEXT_PENDING, 'context_pending'],
    [AttemptStatus.DISPATCHED, 'dispatched'],
    [AttemptStatus.RUNNING, 'running'],
    [AttemptStatus.KILLING, 'killing'],
    [AttemptStatus.SUCCEEDED, 'succeeded'],
    [AttemptStatus.FAILED, 'failed'],
    [AttemptStatus.SKIPPED, 'skipped'],
    [AttemptStatus.KILLED, 'killed'],
  ] as const)('projects attempt status %s as %s', (status, expected) => {
    const event = adapt({ case: 'attemptStatus', value: { status } })
    expect(event).toMatchObject({ event_type: 'attempt_status', payload: { status: expected } })
  })

  it.each([
    [undefined, null],
    [OutputResolutionOrigin.EXECUTED, 'executed'],
    [OutputResolutionOrigin.CACHED, 'cached'],
    [OutputResolutionOrigin.SEEDED, 'seeded'],
    [OutputResolutionOrigin.RUN_PROJECTION, 'run_projection'],
  ] as const)('projects output resolution %s as %s', (resolutionOrigin, expected) => {
    const event = adapt({
      case: 'attemptStatus',
      value: {
        status: AttemptStatus.SUCCEEDED,
        resolutionOrigin,
        message: 'done',
        effectiveCacheKey: 'cache-1',
        outputs: [
          { outputName: 'weights', executionOutputId: 'output-1', valueKind: OutputValueKind.BLOB },
          { outputName: 'report', executionOutputId: 'output-2', valueKind: OutputValueKind.ARTIFACT },
        ],
      },
    })
    expect(event).toMatchObject({
      event_type: 'attempt_status',
      payload: {
        resolution: expected,
        message: 'done',
        effective_cache_key: 'cache-1',
        outputs: [
          { output_name: 'weights', execution_output_id: 'output-1', value_kind: 'blob' },
          { output_name: 'report', execution_output_id: 'output-2', value_kind: 'artifact' },
        ],
      },
    })
  })

  it.each([
    [RunStatus.PREPARING, 'preparing'],
    [RunStatus.CREATED, 'created'],
    [RunStatus.RUNNING, 'running'],
    [RunStatus.PAUSED, 'paused'],
    [RunStatus.KILLING, 'killing'],
    [RunStatus.SUCCEEDED, 'succeeded'],
    [RunStatus.FAILED, 'failed'],
    [RunStatus.KILLED, 'killed'],
  ] as const)('projects Run status %s as %s', (status, expected) => {
    const event = adapt({
      case: 'runStatus',
      value: {
        status,
        message: 'state changed',
        pauseInputSchemaJson: status === RunStatus.PAUSED ? '{"type":"object","const":9007199254740993}' : undefined,
        isTerminal: status === RunStatus.SUCCEEDED,
        heldNodeIds: ['node-1'],
        pauseGate: { gateId: 'gate-1', gateFiringId: 'firing-1' },
        capabilities: {
          canStart: false,
          canPause: true,
          canResume: true,
          canKill: true,
        },
      },
    })
    expect(event).toMatchObject({
      event_type: 'run_status',
      payload: {
        status: expected,
        message: 'state changed',
        pause_input_schema_json: status === RunStatus.PAUSED ? '{"type":"object","const":9007199254740993}' : null,
        held_node_ids: ['node-1'],
        pause_gate: { gate_id: 'gate-1', gate_firing_id: 'firing-1' },
        capabilities: { can_start: false, can_pause: true, can_resume: true, can_kill: true },
      },
    })
  })

  it.each([
    [LogLevel.DEBUG, 'debug'],
    [LogLevel.INFO, 'info'],
    [LogLevel.WARNING, 'warning'],
    [LogLevel.ERROR, 'error'],
  ] as const)('projects log level %s as %s', (level, expected) => {
    expect(adapt({
      case: 'log',
      value: { message: 'worker output', level, source: 'runner', traceback: 'trace' },
    })).toMatchObject({
      event_type: 'log',
      payload: { message: 'worker output', level: expected, source: 'runner', traceback: 'trace' },
    })
  })

  it('projects a fired gate with exact budgets and all action result variants', () => {
    const event = adapt(gatePayload({
      case: 'fired',
      value: {
        gateId: 'gate-1',
        gateFiringId: 'firing-1',
        gateName: 'watch-loss',
        triggerEventId: 44n,
        triggerRunSequence: 45n,
        budgetBefore: { budget: { case: 'unlimited', value: {} } },
        budgetAfter: { budget: { case: 'remaining', value: 2n } },
        actions: [
          { action: GateActionKind.PAUSE, status: GateActionStatus.PENDING },
          { action: GateActionKind.HOLD, status: GateActionStatus.SUCCEEDED, nodeIds: ['node-1'] },
          { action: GateActionKind.KILL, status: GateActionStatus.SKIPPED, reason: 'not needed' },
          {
            action: GateActionKind.WAKE,
            status: GateActionStatus.FAILED,
            outcome: 'provider failure',
            delivery: 'agent',
            agentId: 'aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee',
          },
        ],
      },
    }))

    expect(event).toMatchObject({
      event_type: 'gate',
      payload: { change: 'fired',
        gate_id: 'gate-1',
        trigger_event_id: '44',
        trigger_run_sequence: '45',
        budget_before: null,
        budget_after: 2n,
        actions: [
          { action: 'pause', status: 'pending' },
          { action: 'hold', status: 'succeeded', node_ids: ['node-1'] },
          { action: 'kill', status: 'skipped', reason: 'not needed' },
          { action: 'wake', status: 'failed', outcome: 'provider failure', delivery: 'agent', agent_id: 'aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee' },
        ],
      },
    })
  })

  it('projects placement evidence by backend and preserves queue timestamps', () => {
    const enqueuedAt = timestampFromDate(new Date('2026-08-25T10:00:00Z'))
    const expiresAt = timestampFromDate(new Date('2026-08-25T10:05:00Z'))
    const event = adapt({
      case: 'placementQueueDepth',
      value: {
        computePoolId: 'pool-1',
        attemptId: 'attempt-1',
        resourceClass: 'cpu',
        backends: [ExecutionBackend.PROCESS, ExecutionBackend.DOCKER, ExecutionBackend.KUBERNETES],
        queueDepth: 3,
        poolDepth: 7,
        depthByBackend: [
          { backend: ExecutionBackend.PROCESS, depth: 1 },
          { backend: ExecutionBackend.DOCKER, depth: 2 },
          { backend: ExecutionBackend.KUBERNETES, depth: 0 },
        ],
        enqueuedAt,
        queueExpiresAt: expiresAt,
      },
    })

    expect(event).toMatchObject({
      event_type: 'placement_queue_depth',
      payload: {
        compute_pool_id: 'pool-1',
        attempt_id: 'attempt-1',
        resource_class: 'cpu',
        backends: ['process', 'docker', 'kubernetes'],
        queue_depth: 3,
        pool_depth: 7,
        depth_by_backend: { process: 1, docker: 2, kubernetes: 0 },
        enqueued_at: '2026-08-25T10:00:00.000000Z',
        queue_expires_at: '2026-08-25T10:05:00.000000Z',
      },
    })
  })

  it('projects authored pause, hold, kill, and privacy-safe wake actions', () => {
    const event = adapt(gatePayload({
      case: 'created',
      value: {
        gateId: 'gate-1',
        gateName: 'control',
        source: GateSource.RUNTIME,
        budget: { budget: { case: 'remaining', value: 5n } },
        actions: [
          { action: { case: 'pause', value: { runs: { runIds: ['run-a', 'run-b'] } } } },
          { action: { case: 'hold', value: { target: { case: 'node', value: 'node-1' } } } },
          { action: { case: 'kill', value: { target: { case: 'run', value: {} } } } },
          { action: { case: 'kill', value: { target: { case: 'block', value: { repoUrl: 'example.test/repo', blockKey: 'train.py:train' } } } } },
          {
            action: {
              case: 'wake',
              value: {
                context: 'Continue exactly.',
                target: { case: 'agentId', value: 'aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee' },
              },
            },
          },
          {
            action: {
              case: 'wake',
              value: {
                context: 'Start a fresh turn.',
                approvalMode: AgentApprovalMode.ASK,
                authority: {
                  authority: {
                    case: 'builtInRole',
                    value: BuiltInLabRole.VIEWER,
                  },
                },
                target: { case: 'agentMode', value: WakeAgentMode.NEW_EACH },
                modelSelector: { modelKey: 'gemini', connectionName: 'google' },
              },
            },
          },
        ],
      },
    }))

    expect(event).toMatchObject({
      event_type: 'gate',
      payload: { change: 'created',
        source: 'runtime',
        budget: 5n,
        actions: [
          { action: 'pause', action_params: { run_ids: ['run-a', 'run-b'] } },
          { action: 'hold', action_params: { node: 'node-1' } },
          { action: 'kill', action_params: {} },
          { action: 'kill', action_params: { block: { repo_url: 'example.test/repo', block_key: 'train.py:train' } } },
          { action: 'wake', action_params: { context: 'Continue exactly.', agent_mode: 'exact', agent_id: 'aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee' } },
          {
            action: 'wake',
            action_params: {
              context: 'Start a fresh turn.',
              approval_mode: 'ask',
              authority: { kind: 'lab_role', role: { kind: 'built_in', role: 'viewer' } },
              agent_mode: 'new_each',
              agent_id: null,
              model_selector: { model_key: 'gemini', connection: 'google' },
            },
          },
        ],
      },
    })

    expect(adapt(gatePayload({
      case: 'created',
      value: {
        gateId: 'profile-gate',
        gateName: 'profile',
        source: GateSource.PROFILE,
        budget: { budget: { case: 'unlimited', value: {} } },
      },
    }))).toMatchObject({
      event_type: 'gate',
      payload: { change: 'created', source: 'profile', budget: null },
    })
  })

  it('projects the remaining gate lifecycle and node-control events', () => {
    expect(adapt(gatePayload({
      case: 'budgetSet',
      value: {
        gateId: 'gate-1',
        gateName: 'budget',
        budgetBefore: { budget: { case: 'remaining', value: 4n } },
        budgetAfter: { budget: { case: 'remaining', value: 3n } },
        activeFromSequence: 20n,
      },
    }))).toMatchObject({
      event_type: 'gate',
      payload: { change: 'budget_set', budget_before: 4n, budget_after: 3n, active_from_sequence: '20' },
    })

    expect(adapt(gatePayload({
      case: 'retired',
      value: {
        gateId: 'gate-1',
        gateName: 'budget',
        effectiveThroughSequence: 20n,
        retiredFromSequence: 21n,
      },
    }))).toMatchObject({
      event_type: 'gate',
      payload: { change: 'retired', effective_through_sequence: '20', retired_from_sequence: '21' },
    })

    expect(adapt({
      case: 'nodesHeld',
      value: {
        nodeIds: ['node-1'],
        gateId: 'gate-1',
        gateFiringId: 'firing-1',
        gateName: 'hold',
      },
    })).toMatchObject({
      event_type: 'nodes_held',
      payload: { node_ids: ['node-1'], gate_firing_id: 'firing-1' },
    })

    expect(adapt({
      case: 'nodesReleased',
      value: { nodeIds: ['node-1'], releasedByUserId: 'user-1', source: 'manual' },
    })).toMatchObject({
      event_type: 'nodes_released',
      payload: { node_ids: ['node-1'], released_by_user_id: 'user-1', source: 'manual' },
    })
  })
})

describe('runEventAdapter fail-closed boundaries', () => {
  it('rejects malformed canonical envelopes', () => {
    const noDisplay = create(RunEventSchema, {
      ...baseEvent(),
      display: undefined,
      payload: gatePayload({ case: 'error', value: { triggerEventId: 1n, failure: { kind: FailureKind.INTERNAL, code: "gate_evaluation_failed", message: "Invalid gate graph", certainty: FailureCertainty.KNOWN } } }),
    })
    const noTimestamp = create(RunEventSchema, {
      ...baseEvent(),
      createdAt: undefined,
      payload: gatePayload({ case: 'error', value: { triggerEventId: 1n, failure: { kind: FailureKind.INTERNAL, code: "gate_evaluation_failed", message: "Invalid gate graph", certainty: FailureCertainty.KNOWN } } }),
    })
    const noPayload = create(RunEventSchema, baseEvent())
    const unknownSeverity = create(RunEventSchema, {
      ...baseEvent(),
      display: { category: 'bad', severity: 99 as RunEventDisplaySeverity, summary: 'bad' },
      payload: gatePayload({ case: 'error', value: { triggerEventId: 1n, failure: { kind: FailureKind.INTERNAL, code: "gate_evaluation_failed", message: "Invalid gate graph", certainty: FailureCertainty.KNOWN } } }),
    })

    expectInvalid(() => runEvent(noDisplay), 'Canonical Run event omitted its display projection')
    expectInvalid(() => runEvent(noTimestamp), 'Canonical Run event omitted created_at')
    expectInvalid(() => runEvent(noPayload), 'Canonical Run event contains an unspecified payload')
    expectInvalid(() => runEvent(unknownSeverity), 'Run event contains unknown display severity 99')
  })

  it('rejects unsafe progress and invalid step enumerations', () => {
    expectInvalid(
      () => adapt({
        case: 'progress',
        value: { current: BigInt(Number.MAX_SAFE_INTEGER) + 1n, total: 1n },
      }),
      "progress.current exceeds the browser's exact integer range",
    )
    expectInvalid(
      () => adapt({
        case: 'progress',
        value: { current: 1n, total: BigInt(Number.MAX_SAFE_INTEGER) + 1n },
      }),
      "progress.total exceeds the browser's exact integer range",
    )
    expectInvalid(
      () => adapt({ case: 'attemptStatus', value: { status: 99 as AttemptStatus } }),
      'Run event contains unknown attempt status 99',
    )
    expectInvalid(
      () => adapt({
        case: 'attemptStatus',
        value: {
          status: AttemptStatus.SUCCEEDED,
          resolutionOrigin: 99 as OutputResolutionOrigin,
        },
      }),
      'Run event contains unknown output resolution 99',
    )
    expectInvalid(
      () => adapt({
        case: 'attemptStatus',
        value: {
          status: AttemptStatus.SUCCEEDED,
          outputs: [{ outputName: 'bad', executionOutputId: 'output', valueKind: 99 as OutputValueKind }],
        },
      }),
      'Run event contains unknown output kind 99',
    )
  })

  it('rejects unknown lifecycle, gate, and placement enumerations', () => {
    expectInvalid(
      () => adapt({
        case: 'runStatus',
        value: { status: 99 as RunStatus, capabilities: {} },
      }),
      'Run event contains unknown Run status 99',
    )
    expectInvalid(
      () => adapt({ case: 'runStatus', value: { status: RunStatus.RUNNING } }),
      'Run status event omitted capabilities',
    )
    expectInvalid(
      () => adapt({ case: 'log', value: { message: 'bad', level: 99 as LogLevel } }),
      'Run event contains unknown log level 99',
    )
    expectInvalid(
      () => adapt({
        case: 'placementQueueDepth',
        value: { computePoolId: 'pool', resourceClass: 'cpu', backends: [99 as ExecutionBackend] },
      }),
      'Run event contains unknown execution backend 99',
    )
    expectInvalid(
      () => adapt(gatePayload({
        case: 'created',
        value: {
          gateId: 'gate',
          gateName: 'bad-source',
          source: 99 as GateSource,
          budget: { budget: { case: 'remaining', value: 1n } },
        },
      })),
      'Run event contains unknown gate source 99',
    )
    expectInvalid(
      () => adapt(gatePayload({
        case: 'fired',
        value: {
          gateId: 'gate',
          gateFiringId: 'firing',
          gateName: 'bad-action',
          budgetBefore: { budget: { case: 'remaining', value: 1n } },
          budgetAfter: { budget: { case: 'remaining', value: 0n } },
          actions: [{ action: 99 as GateActionKind, status: GateActionStatus.PENDING }],
        },
      })),
      'Run event contains unknown gate action 99',
    )
    expectInvalid(
      () => adapt(gatePayload({
        case: 'fired',
        value: {
          gateId: 'gate',
          gateFiringId: 'firing',
          gateName: 'bad-status',
          budgetBefore: { budget: { case: 'remaining', value: 1n } },
          budgetAfter: { budget: { case: 'remaining', value: 0n } },
          actions: [{ action: GateActionKind.PAUSE, status: 99 as GateActionStatus }],
        },
      })),
      'Run event contains unknown gate action status 99',
    )
  })

  it('rejects incomplete gate authoring projections', () => {
    const gate = (action: RunEventPayload) => () => adapt(action)
    expectInvalid(
      gate(gatePayload({
        case: 'created',
        value: { gateId: 'gate', gateName: 'missing-budget', source: GateSource.RUNTIME },
      })),
      'Run event omitted gate budget',
    )
    expectInvalid(
      gate(gatePayload({
        case: 'created',
        value: {
          gateId: 'gate',
          gateName: 'empty-budget',
          source: GateSource.RUNTIME,
          budget: {},
        },
      })),
      'Run event contains an unspecified gate budget',
    )
    expectInvalid(
      gate(gatePayload({
        case: 'created',
        value: {
          gateId: 'gate',
          gateName: 'empty-action',
          source: GateSource.RUNTIME,
          budget: { budget: { case: 'remaining', value: 1n } },
          actions: [{}],
        },
      })),
      'Run event contains an unspecified gate action',
    )
    expectInvalid(
      gate(gatePayload({
        case: 'created',
        value: {
          gateId: 'gate',
          gateName: 'missing-wake-target',
          source: GateSource.RUNTIME,
          budget: { budget: { case: 'remaining', value: 1n } },
          actions: [{
            action: {
              case: 'wake',
              value: { context: 'inspect' },
            },
          }],
        },
      })),
      'Public Run event omitted its wake target',
    )
    expectInvalid(
      gate(gatePayload({
        case: 'created',
        value: {
          gateId: 'gate',
          gateName: 'bad-mode',
          source: GateSource.RUNTIME,
          budget: { budget: { case: 'remaining', value: 1n } },
          actions: [{
            action: {
              case: 'wake',
              value: {
                context: 'bad',
                target: { case: 'agentMode', value: 99 as WakeAgentMode },
              },
            },
          }],
        },
      })),
      'Run event contains unknown wake transcript mode 99',
    )
    expectInvalid(
      gate(gatePayload({
        case: 'created',
        value: {
          gateId: 'gate',
          gateName: 'exact-selector',
          source: GateSource.RUNTIME,
          budget: { budget: { case: 'remaining', value: 1n } },
          actions: [{
            action: {
              case: 'wake',
              value: {
                context: 'bad',
                target: { case: 'agentMode', value: WakeAgentMode.EXACT },
                modelSelector: { modelKey: 'gemini' },
              },
            },
          }],
        },
      })),
      'Public Run event attached creation settings to an exact wake',
    )
    expectInvalid(
      gate(gatePayload({
        case: 'created',
        value: {
          gateId: 'gate',
          gateName: 'exact-authority',
          source: GateSource.RUNTIME,
          budget: { budget: { case: 'remaining', value: 1n } },
          actions: [{
            action: {
              case: 'wake',
              value: {
                context: 'bad',
                target: { case: 'agentMode', value: WakeAgentMode.EXACT },
                authority: { authority: { case: 'owner', value: {} } },
              },
            },
          }],
        },
      })),
      'Public Run event attached creation settings to an exact wake',
    )
  })
})
