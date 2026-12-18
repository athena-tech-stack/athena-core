export const MUTED_DOT_CLASS = 'bg-fg-subtle'
export const ACTIVE_PULSE_DOT_CLASS = 'bg-athena-500 animate-pulse rounded-full'
export const WAITING_PULSE_DOT_CLASS = 'bg-blue-400 animate-pulse rounded-full'
export const ATTENTION_PULSE_DOT_CLASS = 'bg-amber-400 animate-pulse rounded-full'
export const KILLING_PULSE_DOT_CLASS = 'bg-orange-500 animate-pulse rounded-full'
export const SUCCESS_DOT_CLASS = 'bg-success'
export const ERROR_DOT_CLASS = 'bg-error'

/** Every durable execution-attempt status projected to a run canvas. */
export type NodeExecutionStatus =
  | 'pending'
  | 'pending_placement'
  | 'context_pending'
  | 'dispatched'
  | 'running'
  | 'killing'
  | 'succeeded'
  | 'failed'
  | 'skipped'
  | 'killed'

export const NODE_STATUS_DOT_CLASS: Record<NodeExecutionStatus, string> = {
  pending: MUTED_DOT_CLASS,
  pending_placement: WAITING_PULSE_DOT_CLASS,
  context_pending: WAITING_PULSE_DOT_CLASS,
  dispatched: WAITING_PULSE_DOT_CLASS,
  running: ACTIVE_PULSE_DOT_CLASS,
  killing: KILLING_PULSE_DOT_CLASS,
  succeeded: SUCCESS_DOT_CLASS,
  failed: ERROR_DOT_CLASS,
  skipped: MUTED_DOT_CLASS,
  killed: MUTED_DOT_CLASS,
}

export function getNodeStatusDotClass(status: string): string {
  return NODE_STATUS_DOT_CLASS[status as NodeExecutionStatus] ?? MUTED_DOT_CLASS
}
