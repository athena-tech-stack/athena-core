import type { AgentOutput, AgentOutputMetadata } from './types'

type Approval = NonNullable<AgentOutputMetadata['approval']>
type Invocation = {
  call?: AgentOutput
  result?: AgentOutput
  requestId?: string
  observedState?: string | null
}

type HistoryEntry = { output: AgentOutput; result?: AgentOutput }
export type ToolCallState =
  | 'planned'
  | 'ready'
  | 'running'
  | 'waiting_approval'
  | 'failed'
  | 'denied'
  | 'abandoned'
  | 'succeeded'

const TERMINAL_TOOL_CALL_STATES: ReadonlySet<string> = new Set<ToolCallState>([
  'abandoned',
  'failed',
  'denied',
  'succeeded',
])

const TOOL_CALL_STATUS_LABELS: Readonly<Record<ToolCallState, { label: string; spinner: boolean }>> = {
  planned: { label: 'Queued', spinner: false },
  ready: { label: 'Ready', spinner: false },
  running: { label: 'Running', spinner: true },
  waiting_approval: { label: 'Awaiting approval', spinner: false },
  failed: { label: 'Failed', spinner: false },
  denied: { label: 'Denied', spinner: false },
  abandoned: { label: 'Stopped', spinner: false },
  succeeded: { label: 'Completed', spinner: false },
}

export function describeToolCallStatus(toolCall: AgentOutput): { label: string; spinner: boolean } {
  const decision = toolCall.metadata?.approval?.decision
  const state = typeof toolCall.metadata?.state === 'string' ? toolCall.metadata.state : null
  if (decision && (state === 'waiting_approval' || state === 'planned')) {
    return { label: decision, spinner: false }
  }
  if (state && state in TOOL_CALL_STATUS_LABELS) {
    return TOOL_CALL_STATUS_LABELS[state as ToolCallState]
  }
  return TOOL_CALL_STATUS_LABELS.running
}

// Match calls by Athena call ID and interactions by typed call/request IDs.
// A page can start mid-invocation, so keep unmatched records visible.
export function projectToolHistory(outputs: AgentOutput[]) {
  const invocations = new Map<string, Invocation>()
  const approvalRequests = new Set<string>()
  const questionCalls = new Set<string>()
  const decisions = new Map<string, Approval['decision']>()

  outputs.forEach((output) => {
    const event = output.type === 'agent_interaction' ? output.interaction : null
    if (event?.kind === 'question_request' && output.metadata?.turn_call_id) {
      questionCalls.add(output.metadata.turn_call_id)
    }
    if (event?.kind === 'approval_request') approvalRequests.add(event.request_id)
    if (event?.kind === 'approval_response') {
      decisions.set(event.request_id, event.approved ? 'Approved' : 'Rejected')
    }

    const id = output.metadata?.turn_call_id
    if (!id) return
    const invocation = invocations.get(id) ?? {}
    invocations.set(id, invocation)
    if (output.type === 'tool_call') invocation.call = output
    if (output.type === 'tool_result') invocation.result = output
    if (event?.kind === 'approval_request' || event?.kind === 'approval_response') {
      invocation.requestId = event.request_id
      invocation.observedState = output.metadata?.state
    }
  })

  const entries: HistoryEntry[] = []
  let hasPendingToolCall = false
  outputs.forEach((output) => {
    const id = output.metadata?.turn_call_id
    const invocation = id ? invocations.get(id) : undefined
    const event = output.type === 'agent_interaction' ? output.interaction : null
    if ((output.type === 'tool_call' || output.type === 'tool_result')
      && id && questionCalls.has(id) && invocation?.result?.metadata?.is_error === false) return
    if (output.type === 'tool_result' && invocation?.call) return
    if (event?.kind === 'approval_request' || event?.kind === 'approval_response') {
      if (invocation?.call || invocation?.result) return
      if (event.kind === 'approval_response' && approvalRequests.has(event.request_id)) return
    }
    if (output.type !== 'tool_call' && output.type !== 'tool_result' && event?.kind !== 'approval_request') {
      entries.push({ output })
      return
    }

    const result = output.type === 'tool_call' ? invocation?.result : undefined
    const requestId = event?.kind === 'approval_request' ? event.request_id : invocation?.requestId
    let state = output.metadata?.state
    // A live approval can follow a planned call before the next runtime snapshot.
    if (invocation?.observedState && (!state || state === 'planned' || state === 'waiting_approval')) {
      state = invocation.observedState
    }
    if (output.type !== 'tool_result' && !result && !TERMINAL_TOOL_CALL_STATES.has(state ?? '')) {
      if (output.type === 'tool_call') hasPendingToolCall = true
    }
    const approval: Approval | undefined = requestId ? {
      requestId,
      decision: decisions.get(requestId) ?? (state === 'abandoned' ? 'Stopped' : undefined),
    } : undefined
    const projected = approval || state !== output.metadata?.state
      ? { ...output, metadata: { ...output.metadata, state, approval } }
      : output
    entries.push({ output: projected, result })
  })
  return { entries, hasPendingToolCall }
}
