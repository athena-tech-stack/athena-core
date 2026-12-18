import type { RunPlacementSummary } from '@/types'

/** Format the server-owned placement aggregate; null never triggers reconstruction. */
export function formatPlacementTrail(placement: RunPlacementSummary | null): string | null {
  if (!placement) return null
  const { compute_pool_name: pool, compute_endpoint_name: endpoint, execution_backend: backend } = placement
  if (!pool && !endpoint && !backend) return null
  const poolPart = pool ? `pool ${pool}` : null
  if (placement.mixed) return poolPart ? `${poolPart} · mixed` : 'mixed'
  const parts = [poolPart, endpoint, backend === 'process' ? null : backend].filter(Boolean)
  return parts.length > 0 ? parts.join(' ▸ ') : null
}
