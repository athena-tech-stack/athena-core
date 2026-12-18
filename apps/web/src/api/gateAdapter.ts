import { fromJson, type JsonValue } from '@bufbuild/protobuf'

import {
  GateSchema,
  GateFiringListSchema,
  RunOverlaySchema,
  type Gate as ProtoGate,
  type GatePredicateDisplayNode as ProtoDisplayNode,
} from '@/api/generated/proto/athena/run/v1/gate_pb'
import type { GateActionResult } from '@/api/generated/proto/athena/run/v1/event_pb'
import {
  gateAction, gateActionKind, gateActionStatus, gateBudget, gateSource, runEvent,
} from './runEventAdapter'
import { protoTimestampIso } from './protoTimestamp'
import type { GatePredicateDisplayNode, RunOverlay } from '@/types'

function required<T>(value: T | undefined, field: string): T {
  if (value === undefined) throw new Error(`Gate response omitted ${field}`)
  return value
}

function budget(value: Parameters<typeof gateBudget>[0]): number | null {
  const remaining = gateBudget(value)
  if (remaining === null) return null
  if (remaining > BigInt(Number.MAX_SAFE_INTEGER)) throw new Error('Gate budget exceeds exact browser range')
  return Number(remaining)
}

export function gateProjection(value: ProtoGate) {
  const definition = required(value.definition, 'definition')
  const predicate = required(definition.predicate, 'predicate')
  const kind = required(predicate.predicate.case, 'predicate variant')
  return {
    id: value.id,
    run_id: value.runId,
    name: definition.name,
    description: definition.description ?? null,
    predicate_kind: kind.replace(/[A-Z]/g, (letter) => `_${letter.toLowerCase()}`),
    predicate_summary: value.predicateSummary,
    actions: definition.actions.map((action) => {
      const projected = gateAction(action)
      if (projected.action === 'wake') {
        projected.action_params.agent_id = value.resolvedWakeAgentId ?? projected.action_params.agent_id
      }
      return projected
    }),
    budget: budget(definition.budget),
    ...(definition.inputSchemaJson !== undefined
      ? { input_schema_json: definition.inputSchemaJson }
      : {}),
    source: gateSource(value.source),
    active_from_sequence: value.activeFromSequence.toString(),
    retired_from_sequence: value.retiredFromSequence?.toString() ?? null,
    created_at: protoTimestampIso(required(value.createdAt, 'created_at')),
    updated_at: protoTimestampIso(required(value.updatedAt, 'updated_at')),
  }
}

function display(value: ProtoDisplayNode): GatePredicateDisplayNode {
  return {
    label: value.label,
    ...(value.detail !== undefined ? { detail: value.detail } : {}),
    ...(value.reference.case === 'block' ? {
      reference: { block: { repo_url: value.reference.value.repoUrl, block_key: value.reference.value.blockKey } },
    } : value.reference.case === 'gateId' ? { reference: { gate_id: value.reference.value } } : {}),
    children: value.children.map(display),
  }
}

export function decodeGateInspect(json: JsonValue) {
  const value = fromJson(GateSchema, json)
  return {
    ...gateProjection(value),
    created_by: value.createdBy ?? null,
    predicate: required(required(value.definition, 'definition').predicate, 'predicate'),
    predicate_display: display(required(value.predicateDisplay, 'predicate_display')),
  }
}

export function decodeRunOverlay(json: JsonValue): RunOverlay {
  const value = fromJson(RunOverlaySchema, json)
  return { run_id: value.runId, gates: value.gates.map(gateProjection) }
}

function result(value: GateActionResult) {
  return {
    ...(value.outcome !== undefined ? { outcome: value.outcome } : {}),
    ...(value.delivery !== undefined ? { delivery: value.delivery } : {}),
    ...(value.reason !== undefined ? { reason: value.reason } : {}),
    ...(value.agentId !== undefined ? { agent_id: value.agentId } : {}),
    ...(value.targetCount !== undefined ? { target_count: value.targetCount } : {}),
    ...(value.nodeIds.length ? { node_ids: [...value.nodeIds] } : {}),
  }
}

export function decodeGateFirings(json: JsonValue) {
  const value = fromJson(GateFiringListSchema, json)
  return {
    has_more: value.hasMore,
    next_before_sequence: value.nextBeforeSequence?.toString() ?? null,
    firings: value.firings.map((firing) => {
      const trigger = runEvent(required(firing.triggerEvent, 'trigger_event'))
      return {
        firing_id: firing.firingId,
        gate_id: firing.gateId,
        trigger_event: trigger,
        trigger_run_sequence: trigger.run_sequence,
        budget_before: budget(firing.budgetBefore),
        budget_after: budget(firing.budgetAfter),
        fired_at: protoTimestampIso(required(firing.firedAt, 'fired_at')),
        decisions: firing.decisions.map(decision => ({
          run_id: decision.runId ?? null,
          node_ids: [...decision.nodeIds],
          input_json: decision.inputJson ?? null,
          resolved_at: protoTimestampIso(required(decision.resolvedAt, 'decision resolved_at')),
        })),
        resolved_at: firing.resolvedAt ? protoTimestampIso(firing.resolvedAt) : null,
        has_open_reviews: firing.hasOpenReviews,
        actions: firing.actions.map((action) => {
          const outcome = required(action.result, 'action result')
          return {
            action_index: action.actionIndex,
            action: gateActionKind(outcome.action),
            status: gateActionStatus(outcome.status),
            result: result(outcome),
            run_results: action.runResults.map((target) => {
              const delivery = required(target.result, 'Run delivery result')
              return { run_id: target.runId, status: gateActionStatus(delivery.status), result: result(delivery) }
            }),
          }
        }),
      }
    }),
  }
}
