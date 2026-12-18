import { create, toJson } from '@bufbuild/protobuf'
import { timestampFromDate } from '@bufbuild/protobuf/wkt'
import { describe, expect, it } from 'vitest'

import {
  GateActionStatus,
  RunEventDisplaySeverity,
} from '@/api/generated/proto/athena/run/v1/event_pb'
import {
  GateFiringListSchema,
  GateSchema,
  RunOverlaySchema,
} from '@/api/generated/proto/athena/run/v1/gate_pb'
import {
  GateActionKind,
  GateSource,
} from '@/api/generated/proto/athena/run/v1/profile_pb'
import { RunStatus } from '@/api/generated/proto/athena/run/v1/run_pb'
import {
  decodeGateFirings,
  decodeGateInspect,
  decodeRunOverlay,
} from '../gateAdapter'

function sampleGate() {
  return create(GateSchema, {
    id: 'gate-1',
    runId: 'run-1',
    source: GateSource.RUNTIME,
    activeFromSequence: 1n,
    createdAt: timestampFromDate(new Date('2026-08-25T10:00:00Z')),
    updatedAt: timestampFromDate(new Date('2026-08-25T10:01:00Z')),
    predicateSummary: 'run paused',
    predicateDisplay: { label: 'Run status', detail: 'paused', children: [] },
    definition: {
      name: 'approval-gate',
      description: 'Notify external reviewer and require typed resolution.',
      predicate: {
        predicate: {
          case: 'runStatus',
          value: { statusMatch: { case: 'status', value: RunStatus.PAUSED } },
        },
      },
      actions: [
        {
          action: {
            case: 'webhook',
            value: {
              url: 'https://hooks.example.test/gate',
              secretRef: 'REVIEW_WEBHOOK_SECRET',
            },
          },
        },
        {
          action: {
            case: 'webhook',
            value: {
              url: 'https://hooks.example.test/audit',
            },
          },
        },
      ],
      budget: { budget: { case: 'remaining', value: 1n } },
      inputSchemaJson: '{"type":"object","required":["approved"]}',
    },
  })
}

describe('gateAdapter', () => {
  it('decodes webhook actions and input_schema_json on inspect and overlay responses', () => {
    const gate = sampleGate()
    const inspected = decodeGateInspect(toJson(GateSchema, gate))
    expect(inspected).toMatchObject({
      id: 'gate-1',
      name: 'approval-gate',
      input_schema_json: '{"type":"object","required":["approved"]}',
      actions: [
        {
          action: 'webhook',
          action_params: {
            url: 'https://hooks.example.test/gate',
            secret_ref: 'REVIEW_WEBHOOK_SECRET',
          },
        },
        {
          action: 'webhook',
          action_params: {
            url: 'https://hooks.example.test/audit',
            secret_ref: null,
          },
        },
      ],
    })

    const overlay = decodeRunOverlay(
      toJson(RunOverlaySchema, create(RunOverlaySchema, { runId: 'run-1', gates: [gate] })),
    )
    expect(overlay.gates).toHaveLength(1)
    expect(overlay.gates[0].input_schema_json).toBe('{"type":"object","required":["approved"]}')
    expect(overlay.gates[0].actions[0]).toEqual({
      action: 'webhook',
      action_params: {
        url: 'https://hooks.example.test/gate',
        secret_ref: 'REVIEW_WEBHOOK_SECRET',
      },
    })
  })

  it('decodes webhook action results and HITL resolution fields on gate firings', () => {
    const firedAt = timestampFromDate(new Date('2026-08-25T10:02:00Z'))
    const resolvedAt = timestampFromDate(new Date('2026-08-25T10:05:00Z'))
    const json = toJson(
      GateFiringListSchema,
      create(GateFiringListSchema, {
        hasMore: false,
        firings: [
          {
            firingId: 'firing-1',
            gateId: 'gate-1',
            triggerEvent: {
              eventId: 12n,
              runId: 'run-1',
              runSequence: 4n,
              createdAt: firedAt,
              display: {
                category: 'run',
                severity: RunEventDisplaySeverity.INFO,
                summary: 'Run paused',
              },
              payload: {
                case: 'log',
                value: { message: 'trigger', level: 2 },
              },
            },
            budgetBefore: { budget: { case: 'remaining', value: 1n } },
            budgetAfter: { budget: { case: 'remaining', value: 0n } },
            firedAt,
            decisions: [{ runId: 'target-1', nodeIds: ['node-a'], inputJson: '{"approved":true}', resolvedAt }],
            resolvedAt,
            actions: [
              {
                actionIndex: 0,
                result: {
                  action: GateActionKind.WEBHOOK,
                  status: GateActionStatus.SUCCEEDED,
                  delivery: 'webhook',
                  outcome: '200 OK',
                },
                runResults: [],
              },
            ],
          },
        ],
      }),
    )

    const decoded = decodeGateFirings(json)
    expect(decoded.firings).toHaveLength(1)
    expect(decoded.firings[0]).toMatchObject({
      firing_id: 'firing-1',
      decisions: [{ run_id: 'target-1', node_ids: ['node-a'], input_json: '{"approved":true}', resolved_at: '2026-08-25T10:05:00.000000Z' }],
      resolved_at: '2026-08-25T10:05:00.000000Z',
      actions: [
        {
          action_index: 0,
          action: 'webhook',
          status: 'succeeded',
          result: { delivery: 'webhook', outcome: '200 OK' },
        },
      ],
    })
  })
})
