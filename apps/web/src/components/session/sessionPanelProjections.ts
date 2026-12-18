import { apiFailure } from '@/api/client'
import { GrpcWebError } from '@/api/grpcWeb'
import { EMPTY_AGENT_PREVIEW, projectAgentLabel } from '@/utils/agentLabel'
import type { AgentOutput, AgentQuestion, PermissionRequest } from '@/components/agent/types'
import type {
  SessionActivePendingRequestSummary,
  SessionActiveRuntimeSummary,
  SessionEntry,
  RunNodeSession,
  SessionSummary,
  SessionTranscriptSummary,
} from '@/types'
import type { Attachment } from '@/types/attachments'

import type { AssistantTextDeltaEvent } from './useSessionStream'
import type { SessionTranscriptTab } from './sessionPanelTypes'

interface StreamingSessionText {
  directive_id: string | null
  stream_id: string
  content: string
  order: number
}

interface LocalPendingUserMessage {
  local_id: string
  idempotency_key: string
  content: string
  attachments: Attachment[]
}

interface TranscriptSelectionOverride {
  sessionId: string
  transcriptId: string | null
}

const OPTIMISTIC_TRANSCRIPT_ID_PREFIX = 'optimistic:'

function agentPreviewLabel(transcript: SessionTranscriptTab): {
  hasPreview: boolean
  text: string
  tabText: string
  muted: boolean
} {
  const projected = projectAgentLabel(transcript)
  return {
    hasPreview: !projected.isCustomTitle && projected.hasPreview,
    text: projected.text,
    tabText: projected.label,
    muted: projected.muted,
  }
}

function sortSessionTranscripts(
  transcripts: SessionTranscriptSummary[],
): SessionTranscriptSummary[] {
  return [...transcripts].sort((left, right) => {
    const ordinalDiff = left.ordinal - right.ordinal
    if (ordinalDiff !== 0) return ordinalDiff
    const createdDiff = Date.parse(left.created_at) - Date.parse(right.created_at)
    if (createdDiff !== 0) return createdDiff
    return left.id.localeCompare(right.id)
  })
}

function projectAllSessionTranscripts(
  hasLinkedNodeContext: boolean,
  listedTranscripts: SessionTranscriptSummary[],
  linkedTranscript: SessionTranscriptSummary | null,
): SessionTranscriptSummary[] {
  if (hasLinkedNodeContext) return []
  if (!linkedTranscript) return listedTranscripts
  if (listedTranscripts.some((transcript) => transcript.id === linkedTranscript.id)) {
    return listedTranscripts
  }
  return [...listedTranscripts, linkedTranscript]
}

function projectClosedSessionTranscripts(
  transcripts: SessionTranscriptSummary[],
): SessionTranscriptSummary[] {
  return [...transcripts]
    .filter((transcript) => !transcript.is_open)
    .sort((left, right) => right.ordinal - left.ordinal)
}

function projectVisibleOpenSessionTranscripts(
  openTranscripts: SessionTranscriptSummary[],
  optimisticTranscripts: SessionTranscriptSummary[],
  hiddenTranscriptIds: ReadonlySet<string>,
): SessionTranscriptSummary[] {
  const mergedById = new Map<string, SessionTranscriptSummary>()
  for (const transcript of openTranscripts) {
    if (!hiddenTranscriptIds.has(transcript.id)) mergedById.set(transcript.id, transcript)
  }
  for (const transcript of optimisticTranscripts) {
    if (!mergedById.has(transcript.id)) mergedById.set(transcript.id, transcript)
  }
  return sortSessionTranscripts([...mergedById.values()])
}

function projectDisplayedSessionTranscripts(
  visibleTranscripts: SessionTranscriptSummary[],
  linkedTranscript: SessionTranscriptSummary | null,
): SessionTranscriptSummary[] {
  if (!linkedTranscript || linkedTranscript.is_open) return visibleTranscripts
  if (visibleTranscripts.some((transcript) => transcript.id === linkedTranscript.id)) {
    return visibleTranscripts
  }
  return sortSessionTranscripts([...visibleTranscripts, linkedTranscript])
}

function projectContextualTranscriptTabs(
  hasLinkedNodeContext: boolean,
  linkedNodeSession: RunNodeSession | null | undefined,
  linkedTranscript: SessionTranscriptSummary | null,
): SessionTranscriptTab[] {
  if (!hasLinkedNodeContext) return []
  const tabs = (linkedNodeSession?.agents ?? []).map((agent) => {
    const hydrated = linkedTranscript?.id === agent.id ? linkedTranscript : null
    return {
      id: agent.id,
      ordinal: agent.ordinal,
      display_name: hydrated?.display_name ?? agent.display_name,
      starter_preview: hydrated?.starter_preview ?? agent.starter_preview,
      is_open: hydrated?.is_open ?? agent.is_open,
      status: hydrated?.status ?? 'idle',
      pending_directive_count: hydrated?.pending_directive_count ?? 0,
      ...(hydrated?.activity !== undefined ? { activity: hydrated.activity } : {}),
      ...(hydrated?.active_tools ? { active_tools: hydrated.active_tools } : {}),
      ...(hydrated?.parent_agent_id ? { parent_agent_id: hydrated.parent_agent_id } : {}),
    }
  })
  if (linkedTranscript && !tabs.some((tab) => tab.id === linkedTranscript.id)) {
    tabs.push({
      id: linkedTranscript.id,
      ordinal: linkedTranscript.ordinal,
      display_name: linkedTranscript.display_name,
      starter_preview: linkedTranscript.starter_preview,
      is_open: linkedTranscript.is_open,
      status: linkedTranscript.status,
      pending_directive_count: linkedTranscript.pending_directive_count,
      ...(linkedTranscript.activity !== undefined ? { activity: linkedTranscript.activity } : {}),
      ...(linkedTranscript.active_tools ? { active_tools: linkedTranscript.active_tools } : {}),
      ...(linkedTranscript.parent_agent_id ? { parent_agent_id: linkedTranscript.parent_agent_id } : {}),
    })
  }
  return tabs.sort((left, right) => left.ordinal - right.ordinal)
}

function resolveActiveTranscript(
  hasLinkedNodeContext: boolean,
  linkedTranscript: SessionTranscriptSummary | null,
  selectedTranscriptId: string | null,
  displayedTranscripts: SessionTranscriptSummary[],
  preserveExplicitSelection: boolean,
  defaultTranscript: SessionTranscriptSummary | null,
): SessionTranscriptSummary | null {
  if (hasLinkedNodeContext) {
    return linkedTranscript?.id === selectedTranscriptId ? linkedTranscript : null
  }
  return (
    displayedTranscripts.find((transcript) => transcript.id === selectedTranscriptId) ??
    (preserveExplicitSelection ? null : defaultTranscript)
  )
}

function isOptimisticTranscriptId(transcriptId: string | null | undefined): boolean {
  return typeof transcriptId === 'string' && transcriptId.startsWith(OPTIMISTIC_TRANSCRIPT_ID_PREFIX)
}

function sessionEntryMatchesPendingUserMessage(
  entry: SessionEntry,
  message: LocalPendingUserMessage,
): boolean {
  return entry.kind === 'user_message'
    && entry.output?.metadata?.idempotency_key === message.idempotency_key
}

function nextTranscriptOrdinal(
  canonical: SessionTranscriptSummary[],
  optimistic: SessionTranscriptSummary[],
): number {
  const allOrdinals = [...canonical, ...optimistic].map((transcript) => transcript.ordinal)
  return (allOrdinals.length > 0 ? Math.max(...allOrdinals) : 0) + 1
}

function transcriptModelRouteId(
  transcript: SessionTranscriptSummary | null | undefined,
): string | null {
  return transcript?.model_route_id ?? null
}

function createOptimisticTranscriptSummary(
  sessionId: string,
  transcriptId: string,
  ordinal: number,
  modelRouteId: string,
  approvalMode: SessionTranscriptSummary['approval_mode'],
): SessionTranscriptSummary {
  const createdAt = new Date().toISOString()
  return {
    id: transcriptId,
    session_id: sessionId,
    ordinal,
    model_route_id: modelRouteId,
    approval_mode: approvalMode,
    display_name: `Agent ${ordinal}`,
    starter_preview: EMPTY_AGENT_PREVIEW,
    is_open: true,
    status: 'idle',
    pending_directive_count: 0,
    active_runtime: null,
    created_at: createdAt,
    ended_at: null,
  }
}

function focusWithoutScroll(element: HTMLElement | null): void {
  if (!element) return
  try {
    element.focus({ preventScroll: true })
  } catch {
    element.focus()
  }
}

function isClosedTranscriptConflict(error: unknown): boolean {
  return apiFailure(error)?.code === 'AGENT_CLOSED'
    || (error instanceof GrpcWebError && error.reason === 'AGENT_CLOSED')
}

function entryOutputToAgentOutput(entry: SessionEntry): AgentOutput | null {
  const output = entry.output
  if (!output) return null

  if (output.type === 'agent_interaction') {
    return {
      type: 'agent_interaction',
      content: output.content,
      interaction: output.interaction,
      metadata: { ...output.metadata },
    }
  }

  return {
    type: output.type,
    content: output.content,
    metadata: { ...output.metadata },
  }
}

function sessionEntriesToOutputs(entries: SessionEntry[]): AgentOutput[] {
  const outputs: AgentOutput[] = []
  for (const entry of entries) {
    const output = entryOutputToAgentOutput(entry)
    if (output) outputs.push(output)
  }
  return outputs
}

function normalizeSessionEntries(entries: SessionEntry[]): SessionEntry[] {
  const byId = new Map<string, SessionEntry>()
  for (const entry of entries) {
    byId.set(entry.id, entry)
  }
  return [...byId.values()].sort((left, right) => {
    const seqDiff = left.seq - right.seq
    if (seqDiff !== 0) return seqDiff
    return left.id.localeCompare(right.id)
  })
}

function committedAssistantStreamIds(entries: SessionEntry[]): Set<string> {
  const streamIds = new Set<string>()
  for (const entry of entries) {
    const streamId = entry.output?.metadata.stream_id
    if (typeof streamId === 'string' && streamId) streamIds.add(streamId)
  }
  return streamIds
}

function activeRuntimePendingRequest(
  activeRuntime: SessionActiveRuntimeSummary | null | undefined,
): SessionActivePendingRequestSummary | null {
  return activeRuntime?.active_pending_request ?? null
}

export function transcriptHasActivity(transcript: {
  status: SessionSummary['status']
  pending_directive_count: number
  activity?: SessionTranscriptSummary['activity']
}): boolean {
  return transcriptActivityTone(transcript) !== null
}

export type TranscriptActivityTone = 'waiting' | 'running' | null

export function transcriptActivityTone(transcript: {
  status: SessionSummary['status']
  pending_directive_count: number
  activity?: SessionTranscriptSummary['activity']
}): TranscriptActivityTone {
  if (transcript.status === 'waiting') return 'waiting'
  if (
    transcript.status === 'processing' ||
    transcript.pending_directive_count > 0 ||
    Boolean(transcript.activity)
  ) {
    return 'running'
  }
  return null
}

export function formatAgentActivity(
  activity: SessionTranscriptSummary['activity'] | string | null | undefined,
  activeTools?: readonly string[] | null,
): string | null {
  if (activity === 'compacting') return 'Compacting'
  if (activity === 'tool') {
    const tools = activeTools?.filter(Boolean) ?? []
    if (tools.length === 1) return `Running ${tools[0]}`
    if (tools.length > 1) return `Running ${tools[0]} +${tools.length - 1}`
    return 'Running tool'
  }
  if (activity === 'model') return 'Thinking'
  return null
}

function sessionHasActiveExecution(
  item: { status: SessionSummary['status']; active_runtime?: SessionActiveRuntimeSummary | null } | null,
): boolean {
  if (!item) return false
  if (item.status === 'waiting') return false
  const request = activeRuntimePendingRequest(item.active_runtime)
  if (request?.state === 'pending') return false
  if (request?.state === 'response_queued') return true
  if (item.status === 'processing') return true
  const phase = item.active_runtime?.turn_phase
  if (phase === 'model_running' || phase === 'scheduling') return true
  return (item.active_runtime?.active_tool_call_count ?? 0) > 0
}

function applyActiveRuntimeToolStates(
  outputs: AgentOutput[],
  activeRuntime: SessionActiveRuntimeSummary | null | undefined,
): AgentOutput[] {
  const runtime = activeRuntime
  if (!runtime) return outputs
  const calls = runtime.active_tool_calls ?? []
  if (calls.length === 0) return outputs
  const callsByToolUseId = new Map(
    calls
      .filter((call) => typeof call.tool_use_id === 'string' && call.tool_use_id.length > 0)
      .map((call) => [call.tool_use_id as string, call]),
  )
  const callsByTurnCallId = new Map(calls.map((call) => [call.turn_call_id, call]))
  return outputs.map((output) => {
    if (output.type !== 'tool_call') return output
    const toolUseId = output.metadata?.tool_use_id
    const turnCallId = output.metadata?.turn_call_id
    const match = (
      (typeof turnCallId === 'string' && turnCallId.length > 0)
        ? callsByTurnCallId.get(turnCallId)
        : undefined
    ) ?? (
      typeof toolUseId === 'string' && toolUseId.length > 0
        ? callsByToolUseId.get(toolUseId)
        : undefined
    )
    if (!match) return output
    return {
      ...output,
      metadata: {
        ...output.metadata,
        turn_call_id: match.turn_call_id,
        tool_index: match.tool_index,
        tool_use_id: match.tool_use_id ?? output.metadata?.tool_use_id,
        state: match.state,
        turn_id: runtime.turn_id,
      },
    }
  })
}

function activeRuntimeQuestion(
  activeRuntime: SessionActiveRuntimeSummary | null | undefined,
): AgentQuestion | null {
  const activeRequest = activeRuntimePendingRequest(activeRuntime)
  if (activeRequest?.state !== 'pending') return null
  if (activeRequest?.kind !== 'session_question') return null
  return activeRequest.question
}

function activeRuntimePermission(
  activeRuntime: SessionActiveRuntimeSummary | null | undefined,
): PermissionRequest | null {
  const activeRequest = activeRuntimePendingRequest(activeRuntime)
  if (activeRequest?.state !== 'pending') return null
  if (activeRequest?.kind !== 'permission_request') return null
  return activeRequest.permission
}

function activeRuntimePendingContext(
  activeRuntime: SessionActiveRuntimeSummary | null | undefined,
) {
  const activeRequest = activeRuntimePendingRequest(activeRuntime)
  if (activeRequest?.state !== 'pending') return undefined
  if (!activeRequest || activeRequest.total <= 1) return undefined
  if (activeRequest.kind !== 'permission_request') return undefined
  const summary = activeRequest.permission?.summary
  if (!summary) return undefined
  return {
    eyebrow: 'Approval phase',
    title: summary,
    currentIndex: Math.max(0, activeRequest.ordinal - 1),
    totalCount: activeRequest.total,
  }
}

function upsertStreamingSessionText(
  current: StreamingSessionText[] | undefined,
  payload: AssistantTextDeltaEvent,
): StreamingSessionText[] {
  const existing = (current ?? []).find((item) => item.stream_id === payload.stream_id)
  const next = (current ?? []).filter((item) => item.stream_id !== payload.stream_id)
  return [
    ...next,
    {
      directive_id: payload.directive_id ?? existing?.directive_id ?? null,
      stream_id: payload.stream_id,
      content: `${existing?.content ?? ''}${payload.delta}`,
      order: existing?.order ?? next.length,
    },
  ]
}

function removeStreamingSessionText(
  current: StreamingSessionText[] | undefined,
  streamId: string,
): StreamingSessionText[] | undefined {
  const next = (current ?? []).filter((item) => item.stream_id !== streamId)
  return next.length > 0 ? next : undefined
}

function sessionStreamingTextToOutputs(
  items: StreamingSessionText[] | undefined,
  committedStreamIds: Set<string>,
): AgentOutput[] {
  return (items ?? [])
    .filter((item) => !committedStreamIds.has(item.stream_id))
    .slice()
    .sort((left, right) => left.order - right.order)
    .flatMap((item) => (
      item.content
        ? [{
            type: 'text' as const,
            content: item.content,
            metadata: {
              role: 'assistant',
              streaming: true,
              stream_id: item.stream_id,
              directive_id: item.directive_id,
            },
          }]
        : []
    ))
}

export {
  OPTIMISTIC_TRANSCRIPT_ID_PREFIX,
  agentPreviewLabel,
  activeRuntimePendingContext,
  activeRuntimePermission,
  activeRuntimeQuestion,
  applyActiveRuntimeToolStates,
  committedAssistantStreamIds,
  createOptimisticTranscriptSummary,
  focusWithoutScroll,
  isClosedTranscriptConflict,
  isOptimisticTranscriptId,
  nextTranscriptOrdinal,
  normalizeSessionEntries,
  projectAllSessionTranscripts,
  projectClosedSessionTranscripts,
  projectContextualTranscriptTabs,
  projectDisplayedSessionTranscripts,
  projectVisibleOpenSessionTranscripts,
  removeStreamingSessionText,
  resolveActiveTranscript,
  sessionEntriesToOutputs,
  sessionEntryMatchesPendingUserMessage,
  sessionHasActiveExecution,
  sessionStreamingTextToOutputs,
  sortSessionTranscripts,
  transcriptModelRouteId,
  upsertStreamingSessionText,
}

export type {
  LocalPendingUserMessage,
  StreamingSessionText,
  TranscriptSelectionOverride,
}
