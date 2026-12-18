import type { ComputeEndpoint, ComputePool } from '@/types'

export interface PoolEndpointEntry {
  endpoint: ComputeEndpoint
  /** Selection key — the endpoint id. */
  key: string
}

/** Zero-capacity authoring daemons have no execution tile. */
export function poolEndpointEntries(pool: ComputePool): PoolEndpointEntry[] {
  return pool.endpoints
    .filter((endpoint) => endpoint.kind !== 'daemon' || endpoint.limit !== 0)
    .map((endpoint) => ({ endpoint, key: endpoint.id }))
}

/** Resolve an endpoint selection across the visible pools. */
export function findSelectedEndpoint(
  pools: ComputePool[],
  key: string | null,
): PoolEndpointEntry | null {
  if (!key) return null
  for (const pool of pools) {
    const entry = poolEndpointEntries(pool).find((candidate) => candidate.key === key)
    if (entry) return entry
  }
  return null
}
