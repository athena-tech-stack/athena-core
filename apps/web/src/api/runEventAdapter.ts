import {
  AgentApprovalMode,
  BuiltInLabRole,
  type AgentAuthority as ProtoAgentAuthority,
} from './generated/proto/athena/common/v1/permissions_pb'
import { protoFailure } from './failure'
import { GrpcWebError } from './grpcWeb'
import { protoTimestampIso } from './protoTimestamp'
import {
  AttemptStatus,
  ExecutionBackend,
} from '@/api/generated/proto/athena/execution/v1/attempt_pb'
import { OutputResolutionOrigin } from '@/api/generated/proto/athena/execution/v1/output_pb'
import {
  GateActionKind,
  GateSource as ProtoGateSource,
  WakeAgentMode,
  type GateAction as ProtoGateAction,
  type GateBudget,
  type HoldGateAction,
  type GateRunTargets,
} from '@/api/generated/proto/athena/run/v1/profile_pb'
import {
  GateActionStatus,
  LogLevel,
  OutputValueKind,
  RunEventDisplaySeverity,
  RunEventType,
  type RunEvent as ProtoRunEvent,
  type GateEvent as ProtoGateEvent,
} from '@/api/generated/proto/athena/run/v1/event_pb'
import { RunStatus as ProtoRunStatus } from '@/api/generated/proto/athena/run/v1/run_pb'
import type {
  AgentAuthority,
  Event,
  GateEventPayload,
  GateActionDefinition,
  RunStatus,
  AttemptResolution,
} from '@/types'

function invalid(message: string): never {
  throw new GrpcWebError(13, message)
}

function safeNumber(value: bigint, field: string): number {
  if (value > BigInt(Number.MAX_SAFE_INTEGER)) {
    return invalid(`${field} exceeds the browser's exact integer range`)
  }
  return Number(value)
}

function requiredTimestamp(
  timestamp: ProtoRunEvent['createdAt'],
  field: string,
): string {
  if (!timestamp) invalid(`Canonical Run event omitted ${field}`)
  return protoTimestampIso(timestamp)
}

function optionalTimestamp(
  timestamp: ProtoRunEvent['createdAt'],
): string | null {
  return timestamp ? protoTimestampIso(timestamp) : null
}

export function attemptStatus(status: AttemptStatus): string {
  switch (status) {
    case AttemptStatus.PENDING:
      return 'pending'
    case AttemptStatus.PENDING_PLACEMENT:
      return 'pending_placement'
    case AttemptStatus.CONTEXT_PENDING:
      return 'context_pending'
    case AttemptStatus.DISPATCHED:
      return 'dispatched'
    case AttemptStatus.RUNNING:
      return 'running'
    case AttemptStatus.KILLING:
      return 'killing'
    case AttemptStatus.SUCCEEDED:
      return 'succeeded'
    case AttemptStatus.FAILED:
      return 'failed'
    case AttemptStatus.SKIPPED:
      return 'skipped'
    case AttemptStatus.KILLED:
      return 'killed'
    default:
      return invalid(`Run event contains unknown attempt status ${status}`)
  }
}

function outputResolution(
  origin: OutputResolutionOrigin | undefined,
): AttemptResolution | 'run_projection' | null {
  switch (origin) {
    case undefined:
      return null
    case OutputResolutionOrigin.EXECUTED:
      return 'executed'
    case OutputResolutionOrigin.CACHED:
      return 'cached'
    case OutputResolutionOrigin.SEEDED:
      return 'seeded'
    case OutputResolutionOrigin.RUN_PROJECTION:
      return 'run_projection'
    default:
      return invalid(`Run event contains unknown output resolution ${origin}`)
  }
}

export function runStatus(status: ProtoRunStatus): RunStatus {
  switch (status) {
    case ProtoRunStatus.PREPARING:
      return 'preparing'
    case ProtoRunStatus.CREATED:
      return 'created'
    case ProtoRunStatus.RUNNING:
      return 'running'
    case ProtoRunStatus.PAUSED:
      return 'paused'
    case ProtoRunStatus.KILLING:
      return 'killing'
    case ProtoRunStatus.SUCCEEDED:
      return 'succeeded'
    case ProtoRunStatus.FAILED:
      return 'failed'
    case ProtoRunStatus.KILLED:
      return 'killed'
    default:
      return invalid(`Run event contains unknown Run status ${status}`)
  }
}

function logLevel(level: LogLevel): 'debug' | 'info' | 'warning' | 'error' {
  switch (level) {
    case LogLevel.DEBUG:
      return 'debug'
    case LogLevel.INFO:
      return 'info'
    case LogLevel.WARNING:
      return 'warning'
    case LogLevel.ERROR:
      return 'error'
    default:
      return invalid(`Run event contains unknown log level ${level}`)
  }
}

function displaySeverity(
  severity: RunEventDisplaySeverity,
): Event['display']['severity'] {
  switch (severity) {
    case RunEventDisplaySeverity.DEBUG:
      return 'debug'
    case RunEventDisplaySeverity.INFO:
      return 'info'
    case RunEventDisplaySeverity.SUCCESS:
      return 'success'
    case RunEventDisplaySeverity.WARNING:
      return 'warning'
    case RunEventDisplaySeverity.ERROR:
      return 'error'
    default:
      return invalid(`Run event contains unknown display severity ${severity}`)
  }
}

function executionBackend(backend: ExecutionBackend): string {
  switch (backend) {
    case ExecutionBackend.PROCESS:
      return 'process'
    case ExecutionBackend.DOCKER:
      return 'docker'
    case ExecutionBackend.KUBERNETES:
      return 'kubernetes'
    default:
      return invalid(`Run event contains unknown execution backend ${backend}`)
  }
}

export function gateSource(source: ProtoGateSource) {
  switch (source) {
    case ProtoGateSource.PROFILE:
      return 'profile' as const
    case ProtoGateSource.RUNTIME:
      return 'runtime' as const
    default:
      return invalid(`Run event contains unknown gate source ${source}`)
  }
}

export function gateActionKind(
  action: GateActionKind,
): GateActionDefinition['action'] {
  switch (action) {
    case GateActionKind.START: return 'start'
    case GateActionKind.RESUME: return 'resume'
    case GateActionKind.PAUSE:
      return 'pause'
    case GateActionKind.HOLD:
      return 'hold'
    case GateActionKind.KILL:
      return 'kill'
    case GateActionKind.WAKE:
      return 'wake'
    case GateActionKind.WEBHOOK:
      return 'webhook'
    default:
      return invalid(`Run event contains unknown gate action ${action}`)
  }
}

export function gateActionStatus(
  status: GateActionStatus,
): 'pending' | 'succeeded' | 'skipped' | 'failed' {
  switch (status) {
    case GateActionStatus.PENDING:
      return 'pending'
    case GateActionStatus.SUCCEEDED:
      return 'succeeded'
    case GateActionStatus.SKIPPED:
      return 'skipped'
    case GateActionStatus.FAILED:
      return 'failed'
    default:
      return invalid(`Run event contains unknown gate action status ${status}`)
  }
}

export function wakeMode(mode: WakeAgentMode) {
  switch (mode) {
    case WakeAgentMode.EXACT:
      return 'exact' as const
    case WakeAgentMode.NEW_ONCE:
      return 'new_once' as const
    case WakeAgentMode.NEW_EACH:
      return 'new_each' as const
    default:
      return invalid(`Run event contains unknown wake transcript mode ${mode}`)
  }
}

function nodeTarget(target: HoldGateAction['target']) {
  switch (target.case) {
    case 'node': return { node: target.value }
    case 'block': return { block: { repo_url: target.value.repoUrl, block_key: target.value.blockKey } }
    default: return invalid('Run event omitted its node target')
  }
}

function gateRunTargets(runs: GateRunTargets | undefined) {
  return runs === undefined ? {} : { run_ids: [...runs.runIds] }
}

export function gateAction(action: ProtoGateAction) {
  switch (action.action.case) {
    case 'start':
    case 'resume':
    case 'pause':
      return { action: action.action.case, action_params: gateRunTargets(action.action.value.runs) }
    case 'hold':
      return {
        action: 'hold' as const,
        action_params: { ...nodeTarget(action.action.value.target), ...(gateRunTargets(action.action.value.runs)) },
      }
    case 'kill':
      return {
        action: 'kill' as const,
        action_params: { ...(action.action.value.target.case === 'run' ? {} : nodeTarget(action.action.value.target)), ...(gateRunTargets(action.action.value.runs)) },
      }
    case 'wake': {
      const wake = action.action.value
      const target = wake.target
      if (target.case !== 'agentMode' && target.case !== 'agentId') {
        return invalid('Public Run event omitted its wake target')
      }
      const agentMode = target.case === 'agentId' ? 'exact' : wakeMode(target.value)
      const agentId = target.case === 'agentId' ? target.value : null
      if (agentMode === 'exact') {
        if (
          wake.modelSelector ||
          wake.approvalMode !== undefined ||
          wake.authority ||
          wake.memoryNamespaces
        ) {
          return invalid('Public Run event attached creation settings to an exact wake')
        }
      }
      return {
        action: 'wake' as const,
        action_params: {
          context: wake.context,
          agent_mode: agentMode,
          agent_id: agentId,
          ...(wake.approvalMode !== undefined
            ? { approval_mode: approvalMode(wake.approvalMode) }
            : {}),
          ...(wake.authority
            ? { authority: agentAuthority(wake.authority) }
            : {}),
          ...(wake.memoryNamespaces
            ? { memory_namespaces: [...wake.memoryNamespaces.names] }
            : {}),
          ...(wake.modelSelector
            ? {
                model_selector: {
                  model_key: wake.modelSelector.modelKey,
                  connection: wake.modelSelector.connectionName ?? null,
                },
              }
            : {}),
        },
      }
    }
    case 'webhook':
      return {
        action: 'webhook' as const,
        action_params: {
          url: action.action.value.url,
          secret_ref: action.action.value.secretRef ?? null,
        },
      }
    default:
      return invalid('Run event contains an unspecified gate action')
  }
}

function approvalMode(mode: AgentApprovalMode): 'ask' | 'edits' | 'skip' {
  switch (mode) {
    case AgentApprovalMode.ASK: return 'ask'
    case AgentApprovalMode.EDITS: return 'edits'
    case AgentApprovalMode.SKIP: return 'skip'
    default: return invalid(`Run event contains unknown approval mode ${mode}`)
  }
}

function agentAuthority(value: ProtoAgentAuthority): AgentAuthority {
  switch (value.authority.case) {
    case 'owner':
      return { kind: 'owner' }
    case 'builtInRole':
      switch (value.authority.value) {
        case BuiltInLabRole.ADMIN: return { kind: 'lab_role', role: { kind: 'built_in', role: 'admin' } }
        case BuiltInLabRole.EDITOR: return { kind: 'lab_role', role: { kind: 'built_in', role: 'editor' } }
        case BuiltInLabRole.VIEWER: return { kind: 'lab_role', role: { kind: 'built_in', role: 'viewer' } }
        default: return invalid(`Run event contains unknown built-in lab role ${value.authority.value}`)
      }
    case 'customRoleId':
      return { kind: 'lab_role', role: { kind: 'custom', role_id: value.authority.value } }
    default:
      return invalid('Run event contains an unspecified agent authority')
  }
}

export function gateBudget(budget: GateBudget | undefined): bigint | null {
  if (!budget) return invalid('Run event omitted gate budget')
  switch (budget.budget.case) {
    case 'unlimited':
      return null
    case 'remaining':
      return budget.budget.value
    default:
      return invalid('Run event contains an unspecified gate budget')
  }
}

export function eventTypeFilter(eventType: string): RunEventType {
  switch (eventType) {
    case 'metric':
      return RunEventType.METRIC
    case 'progress':
      return RunEventType.PROGRESS
    case 'artifact_written':
      return RunEventType.ARTIFACT_WRITTEN
    case 'attempt_status':
      return RunEventType.ATTEMPT_STATUS
    case 'run_status':
      return RunEventType.RUN_STATUS
    case 'log':
      return RunEventType.LOG
    case 'gate':
      return RunEventType.GATE
    case 'placement_queue_depth':
      return RunEventType.PLACEMENT_QUEUE_DEPTH
    case 'nodes_held':
      return RunEventType.NODES_HELD
    case 'nodes_released':
      return RunEventType.NODES_RELEASED
    default:
      return invalid(`Unsupported Run event filter ${eventType}`)
  }
}

export const ALL_RUN_EVENT_TYPES: readonly RunEventType[] = [
  RunEventType.METRIC,
  RunEventType.PROGRESS,
  RunEventType.ARTIFACT_WRITTEN,
  RunEventType.ATTEMPT_STATUS,
  RunEventType.RUN_STATUS,
  RunEventType.LOG,
  RunEventType.GATE,
  RunEventType.PLACEMENT_QUEUE_DEPTH,
  RunEventType.NODES_HELD,
  RunEventType.NODES_RELEASED,
]

export function runEvent(event: ProtoRunEvent): Event {
  if (!event.display) invalid('Canonical Run event omitted its display projection')
  const base = {
    id: event.eventId.toString(),
    run_id: event.runId,
    run_sequence: event.runSequence.toString(),
    execution_attempt_id: event.executionAttemptId ?? null,
    node_id: event.nodeId ?? null,
    event_name: event.eventName ?? null,
    created_at: requiredTimestamp(event.createdAt, 'created_at'),
    display: {
      category: event.display.category,
      severity: displaySeverity(event.display.severity),
      summary: event.display.summary,
      detail: event.display.detail ?? null,
    },
  }

  switch (event.payload.case) {
    case 'metric':
      return {
        ...base,
        event_type: 'metric',
        payload: {
          value: event.payload.value.value,
          step: event.payload.value.step ?? null,
        },
      }
    case 'progress':
      return {
        ...base,
        event_type: 'progress',
        payload: {
          current: safeNumber(event.payload.value.current, 'progress.current'),
          total: safeNumber(event.payload.value.total, 'progress.total'),
          message: event.payload.value.message ?? null,
        },
      }
    case 'artifactWritten':
      return {
        ...base,
        event_type: 'artifact_written',
        payload: {
          artifact_id: event.payload.value.artifactId,
          tags: [...event.payload.value.tags],
        },
      }
    case 'attemptStatus':
      return {
        ...base,
        event_type: 'attempt_status',
        payload: {
          status: attemptStatus(event.payload.value.status),
          message: event.payload.value.message ?? null,
          resolution: outputResolution(event.payload.value.resolutionOrigin),
          effective_cache_key: event.payload.value.effectiveCacheKey ?? null,
          outputs: event.payload.value.outputs.map((output) => ({
            output_name: output.outputName,
            execution_output_id: output.executionOutputId,
            value_kind: output.valueKind === OutputValueKind.BLOB
              ? 'blob'
              : output.valueKind === OutputValueKind.ARTIFACT
                ? 'artifact'
                : invalid(`Run event contains unknown output kind ${output.valueKind}`),
          })),
        },
      }
    case 'runStatus': {
      const capabilities = event.payload.value.capabilities
      if (!capabilities) invalid('Run status event omitted capabilities')
      return {
        ...base,
        event_type: 'run_status',
        payload: {
          status: runStatus(event.payload.value.status),
          message: event.payload.value.message ?? null,
          is_terminal: event.payload.value.isTerminal,
          held_node_ids: [...event.payload.value.heldNodeIds],
          pause_review_id: event.payload.value.pauseReviewId ?? null,
          pause_input_schema_json: event.payload.value.pauseInputSchemaJson ?? null,
          pause_gate: event.payload.value.pauseGate
            ? {
                gate_id: event.payload.value.pauseGate.gateId,
                gate_firing_id:
                  event.payload.value.pauseGate.gateFiringId ?? null,
              }
            : null,
          capabilities: {
            can_start: capabilities.canStart,
            can_pause: capabilities.canPause,
            can_resume: capabilities.canResume,
            can_kill: capabilities.canKill,
          },
        },
      }
    }
    case 'log':
      return {
        ...base,
        event_type: 'log',
        payload: {
          message: event.payload.value.message,
          level: logLevel(event.payload.value.level),
          source: event.payload.value.source ?? null,
          traceback: event.payload.value.traceback ?? null,
        },
      }
    case 'gate':
      return {
        ...base,
        event_type: 'gate',
        payload: gateEvent(event.payload.value),
      }
    case 'placementQueueDepth':
      return {
        ...base,
        event_type: 'placement_queue_depth',
        payload: {
          compute_pool_id: event.payload.value.computePoolId,
          attempt_id: event.payload.value.attemptId ?? null,
          resource_class: event.payload.value.resourceClass,
          backends: event.payload.value.backends.map(executionBackend),
          queue_depth: event.payload.value.queueDepth,
          pool_depth: event.payload.value.poolDepth,
          depth_by_backend: Object.fromEntries(
            event.payload.value.depthByBackend.map((entry) => [
              executionBackend(entry.backend),
              entry.depth,
            ]),
          ),
          enqueued_at: optionalTimestamp(event.payload.value.enqueuedAt),
          queue_expires_at:
            optionalTimestamp(event.payload.value.queueExpiresAt),
        },
      }
    case 'nodesHeld':
      return {
        ...base,
        event_type: 'nodes_held',
        payload: {
          node_ids: [...event.payload.value.nodeIds],
          gate_id: event.payload.value.gateId,
          gate_firing_id: event.payload.value.gateFiringId,
          gate_name: event.payload.value.gateName,
        },
      }
    case 'nodesReleased':
      return {
        ...base,
        event_type: 'nodes_released',
        payload: {
          node_ids: [...event.payload.value.nodeIds],
          released_by_user_id:
            event.payload.value.releasedByUserId ?? null,
          source: event.payload.value.source,
        },
      }
    default:
      return invalid('Canonical Run event contains an unspecified payload')
  }
}

function gateEvent(event: ProtoGateEvent): GateEventPayload {
  const change = event.change
  switch (change.case) {
    case 'fired':
      return {
        change: 'fired',
        gate_id: change.value.gateId,
        gate_firing_id: change.value.gateFiringId,
        gate_name: change.value.gateName,
        trigger_event_id: change.value.triggerEventId.toString(),
        trigger_run_sequence: change.value.triggerRunSequence.toString(),
        budget_before: gateBudget(change.value.budgetBefore),
        budget_after: gateBudget(change.value.budgetAfter),
        actions: change.value.actions.map((action) => ({
          action: gateActionKind(action.action),
          status: gateActionStatus(action.status),
          outcome: action.outcome ?? null,
          delivery: action.delivery ?? null,
          reason: action.reason ?? null,
          node_ids: [...action.nodeIds],
          agent_id: action.agentId ?? null,
          target_count: action.targetCount ?? null,
        })),
      }
    case 'created':
      return {
        change: 'created',
        gate_id: change.value.gateId,
        gate_name: change.value.gateName,
        source: gateSource(change.value.source),
        budget: gateBudget(change.value.budget),
        actions: change.value.actions.map(gateAction),
      }
    case 'budgetSet':
      return {
        change: 'budget_set',
        gate_id: change.value.gateId,
        gate_name: change.value.gateName,
        budget_before: gateBudget(change.value.budgetBefore),
        budget_after: gateBudget(change.value.budgetAfter),
        active_from_sequence: change.value.activeFromSequence.toString(),
      }
    case 'retired':
      return {
        change: 'retired',
        gate_id: change.value.gateId,
        gate_name: change.value.gateName,
        effective_through_sequence:
          change.value.effectiveThroughSequence.toString(),
        retired_from_sequence: change.value.retiredFromSequence.toString(),
      }
    case 'error':
      return {
        change: 'error',
        gate_ids: [...change.value.gateIds],
        failure:
          protoFailure(change.value.failure) ??
          invalid('Canonical gate error omitted a valid failure'),
        trigger_event_id: change.value.triggerEventId.toString(),
      }
    case 'resolved':
      return {
        change: 'resolved',
        gate_id: change.value.gateId,
        gate_firing_id: change.value.gateFiringId,
        gate_name: change.value.gateName,
        payload_json: change.value.payloadJson,
      }
    default:
      return invalid('Canonical gate event contains an unspecified change')
  }
}
