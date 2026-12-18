import {
  FailureKind,
  FailureCertainty,
} from '@/api/generated/proto/athena/common/v1/errors_pb'
import { create } from '@bufbuild/protobuf'
import { timestampFromDate } from '@bufbuild/protobuf/wkt'
import { describe, expect, it } from 'vitest'

import {
  GateActionStatus,
  RunEventDisplaySeverity,
  RunEventSchema,
  RunEventType,
} from '@/api/generated/proto/athena/run/v1/event_pb'
import {
  GateActionKind,
  GateSource,
  WakeAgentMode,
} from '@/api/generated/proto/athena/run/v1/profile_pb'
import { eventTypeFilter, runEvent } from '../runEventAdapter'

function baseEvent() {
  const createdAt = timestampFromDate(new Date('2026-07-29T19:20:21.123Z'))
  createdAt.nanos = 123_456_000
  return {
    eventId: 9n,
    runId: 'run-1',
    runSequence: 3n,
    createdAt,
    display: {
      category: 'gate',
      severity: RunEventDisplaySeverity.ERROR,
      summary: 'Gate evaluation failed',
    },
  }
}

describe('canonical Run event adapter', () => {
  it('preserves the gate error change and its structured failure', () => {
    const event = runEvent(
      create(RunEventSchema, {
        ...baseEvent(),
        payload: {
          case: 'gate',
          value: {
            change: {
              case: 'error',
              value: {
                triggerEventId: 41n,
                gateIds: [],
                failure: {
                  kind: FailureKind.INTERNAL,
                  code: 'gate_evaluation_failed',
                  message: 'Invalid gate graph',
                  retryable: false,
                  certainty: FailureCertainty.KNOWN,
                },
              },
            },
          },
        },
      }),
    )

    expect(event).toMatchObject({
      id: '9',
      run_id: 'run-1',
      run_sequence: '3',
      created_at: '2026-07-29T19:20:21.123456Z',
      event_type: 'gate',
      payload: {
        change: 'error',
        trigger_event_id: '41',
        gate_ids: [],
        failure: {
          kind: 'internal',
          code: 'gate_evaluation_failed',
          message: 'Invalid gate graph',
          retryable: false,
          certainty: 'known',
        },
      },
    })
    expect(eventTypeFilter('gate')).toBe(RunEventType.GATE)
  })

  it('projects the authored selector on a lazy wake', () => {
    const event = runEvent(
      create(RunEventSchema, {
        ...baseEvent(),
        payload: {
          case: 'gate',
          value: {
            change: {
              case: 'created',
              value: {
                gateId: 'gate-1',
                gateName: 'wake-on-failure',
                source: GateSource.PROFILE,
                budget: { budget: { case: 'remaining', value: 1n } },
                actions: [
                  {
                    action: {
                      case: 'wake',
                      value: {
                        context: 'Inspect the failure.',
                        target: {
                          case: 'agentMode',
                          value: WakeAgentMode.NEW_ONCE,
                        },
                        modelSelector: { modelKey: 'gemini-3.6-flash' },
                      },
                    },
                  },
                ],
              },
            },
          },
        },
      }),
    )

    expect(event).toMatchObject({
      event_type: 'gate',
      payload: {
        change: 'created',
        actions: [
          {
            action: 'wake',
            action_params: {
              context: 'Inspect the failure.',
              agent_mode: 'new_once',
              model_selector: {
                model_key: 'gemini-3.6-flash',
                connection: null,
              },
            },
          },
        ],
      },
    })
  })

  it('decodes resolved gate events', () => {
    const event = runEvent(
      create(RunEventSchema, {
        ...baseEvent(),
        payload: {
          case: 'gate',
          value: {
            change: {
              case: 'resolved',
              value: {
                gateId: 'gate-hitl',
                gateFiringId: 'firing-42',
                gateName: 'human-approval',
                payloadJson: '{"approved":true,"note":"looks good"}',
              },
            },
          },
        },
      }),
    )

    expect(event).toMatchObject({
      event_type: 'gate',
      payload: {
        change: 'resolved',
        gate_id: 'gate-hitl',
        gate_firing_id: 'firing-42',
        gate_name: 'human-approval',
        payload_json: '{"approved":true,"note":"looks good"}',
      },
    })
  })

  it('decodes webhook gate actions on created and fired gate events', () => {
    const created = runEvent(
      create(RunEventSchema, {
        ...baseEvent(),
        payload: {
          case: 'gate',
          value: {
            change: {
              case: 'created',
              value: {
                gateId: 'gate-hook',
                gateName: 'notify-slack',
                source: GateSource.RUNTIME,
                budget: { budget: { case: 'remaining', value: 2n } },
                actions: [
                  {
                    action: {
                      case: 'webhook',
                      value: {
                        url: 'https://hooks.example.test/signed',
                        secretRef: 'WEBHOOK_SECRET',
                      },
                    },
                  },
                  {
                    action: {
                      case: 'webhook',
                      value: {
                        url: 'https://hooks.example.test/unsigned',
                      },
                    },
                  },
                ],
              },
            },
          },
        },
      }),
    )

    expect(created).toMatchObject({
      event_type: 'gate',
      payload: {
        change: 'created',
        actions: [
          {
            action: 'webhook',
            action_params: {
              url: 'https://hooks.example.test/signed',
              secret_ref: 'WEBHOOK_SECRET',
            },
          },
          {
            action: 'webhook',
            action_params: {
              url: 'https://hooks.example.test/unsigned',
              secret_ref: null,
            },
          },
        ],
      },
    })

    const fired = runEvent(
      create(RunEventSchema, {
        ...baseEvent(),
        payload: {
          case: 'gate',
          value: {
            change: {
              case: 'fired',
              value: {
                gateId: 'gate-hook',
                gateFiringId: 'firing-99',
                gateName: 'notify-slack',
                triggerEventId: 10n,
                triggerRunSequence: 11n,
                budgetBefore: { budget: { case: 'remaining', value: 2n } },
                budgetAfter: { budget: { case: 'remaining', value: 1n } },
                actions: [
                  {
                    action: GateActionKind.WEBHOOK,
                    status: GateActionStatus.SUCCEEDED,
                    delivery: 'webhook',
                    outcome: '200 OK',
                  },
                ],
              },
            },
          },
        },
      }),
    )

    expect(fired).toMatchObject({
      event_type: 'gate',
      payload: {
        change: 'fired',
        actions: [
          {
            action: 'webhook',
            status: 'succeeded',
            delivery: 'webhook',
            outcome: '200 OK',
          },
        ],
      },
    })
  })
})
