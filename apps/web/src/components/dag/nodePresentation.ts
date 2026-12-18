import { palette } from '@athena/frontend/tokens.js'
import type { HoldInfo, RunStatus, AttemptResolution } from '@/types'
import { getStatusColor } from '@/config/colors'
import {
  ATTENTION_PULSE_DOT_CLASS,
  getNodeStatusDotClass,
  NODE_STATUS_DOT_CLASS,
  type NodeExecutionStatus,
} from '@/constants/statusDots'

export interface ProgressData {
  current: number
  total: number
  message?: string
}

export interface NodeProgressPresentation {
  mode: 'active' | 'complete' | 'partial' | 'paused'
  /** Null is an indeterminate bar, allowed only for active execution. */
  percent: number | null
  label: string | null
}

export interface NodeExecutionPresentation {
  status: NodeExecutionStatus
  phase: NodeExecutionStatus | 'held' | 'paused'
  dotClass: string
  color: string
  active: boolean
  frozen: boolean
  progress: NodeProgressPresentation | null
  childProgress: NodeProgressPresentation | null
  resolution: { kind: 'cached' | 'seeded' | 'skipped'; label: string } | null
}

interface NodeExecutionFacts {
  status?: string | null
  progress?: ProgressData | null
  childProgress?: { done: number; total: number } | null
  resolution?: AttemptResolution | null
  heldInfo?: HoldInfo | null
  runStatus?: RunStatus
}

/** The single interpretation of execution facts for nodes, edges, and the minimap. */
export function deriveNodePresentation(facts: NodeExecutionFacts = {}): NodeExecutionPresentation {
  const status = facts.status && Object.prototype.hasOwnProperty.call(NODE_STATUS_DOT_CLASS, facts.status)
    ? facts.status as NodeExecutionStatus
    : 'pending'
  const terminal = ['succeeded', 'failed', 'skipped', 'killed'].includes(status)
  const phase = terminal || status === 'killing'
    ? status
    : facts.heldInfo
      ? 'held'
      : status === 'running' && facts.runStatus === 'paused'
        ? 'paused'
        : status
  const paused = phase === 'held' || phase === 'paused'

  const presentProgress = (progress: ProgressData | null | undefined): NodeProgressPresentation | null => {
    // Pending attempts must not look active because an earlier attempt reported progress.
    if (status === 'skipped' || (!terminal && status !== 'running' && status !== 'killing')) return null
    const valid = progress && Number.isFinite(progress.current) && progress.current >= 0
      && Number.isFinite(progress.total) && progress.total > 0
    if (!valid) {
      return phase === 'running' ? { mode: 'active', percent: null, label: null } : null
    }
    return {
      mode: status === 'succeeded' ? 'complete' : paused ? 'paused' : phase === 'running' ? 'active' : 'partial',
      percent: Math.min(100, Math.round(progress.current / progress.total * 100)),
      label: progress.message || `${progress.current}/${progress.total}`,
    }
  }

  const resolution = facts.resolution === 'cached' || facts.resolution === 'seeded' || facts.resolution === 'skipped'
    ? { kind: facts.resolution, label: { cached: 'Cached', seeded: 'Seeded', skipped: 'Skipped' }[facts.resolution] }
    : null

  return {
    status,
    phase,
    dotClass: paused ? ATTENTION_PULSE_DOT_CLASS : getNodeStatusDotClass(status),
    color: paused ? palette.amber400 : getStatusColor(status),
    active: phase === 'running',
    frozen: status === 'running' && paused,
    progress: presentProgress(facts.progress),
    childProgress: facts.childProgress
      ? presentProgress({ current: facts.childProgress.done, total: facts.childProgress.total })
      : null,
    resolution,
  }
}

export function sameNodePresentation(a: NodeExecutionPresentation, b: NodeExecutionPresentation): boolean {
  const sameProgress = (left: NodeProgressPresentation | null, right: NodeProgressPresentation | null) =>
    left?.mode === right?.mode && left?.percent === right?.percent && left?.label === right?.label
  return a.status === b.status && a.phase === b.phase
    && a.resolution?.kind === b.resolution?.kind
    && sameProgress(a.progress, b.progress) && sameProgress(a.childProgress, b.childProgress)
}
