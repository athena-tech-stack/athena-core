import type { ComputeFreshness, ComputeResourceStatus } from '@/types'

/**
 * Display tone for a compute resource (pool, runner, or session).
 * A live resource with busy work renders as "busy" (gold pulse).
 */
export type ComputeStatusTone = 'live' | 'busy' | 'disconnected'

export function computeStatusTone(
  status: ComputeResourceStatus,
  busy = 0,
): ComputeStatusTone {
  if (status === 'live') return busy > 0 ? 'busy' : 'live'
  return 'disconnected'
}

const DOT_CLASSES: Record<ComputeStatusTone, string> = {
  live: 'status-dot-success',
  busy: 'status-dot-running',
  disconnected: 'status-dot-offline',
}

export function statusDotClass(tone: ComputeStatusTone): string {
  return DOT_CLASSES[tone]
}

export function statusTooltip(
  tone: ComputeStatusTone,
  freshness?: ComputeFreshness | null,
): string {
  const live = freshness?.live_threshold_seconds
  const retention = freshness?.offline_retention_seconds
  switch (tone) {
    case 'live':
      return live != null
        ? `Live — heartbeated within the last ${live}s`
        : 'Live'
    case 'busy':
      return live != null
        ? `Busy — running work, heartbeated within the last ${live}s`
        : 'Busy — running work'
    case 'disconnected':
      return retention != null
        ? `Offline — retained for ${retention}s after its lease expires`
        : 'Disconnected'
  }
}
