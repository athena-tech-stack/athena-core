import { Trash2 } from 'lucide-react'
import { ConnectionIndicator } from '@/components/ConnectionIndicator'
import type { ComputeFreshness, ComputePool, ComputePoolSlots } from '@/types'
import { computeStatusTone, statusDotClass, statusTooltip } from './computeStatus'
import { poolEndpointEntries } from './poolEndpoints'
import { SessionCard } from './SessionCard'

function poolSlotsLabel(slots: ComputePoolSlots): string {
  return `active ${slots.active_count}/${slots.limit ?? '∞'}`
}

interface PoolCardProps {
  pool: ComputePool
  freshness?: ComputeFreshness | null
  selectedEndpointId: string | null
  highlightedIdentityId?: string | null
  onSelectEndpoint: (endpointId: string) => void
  onRequestDelete: (pool: ComputePool) => void
}

export function PoolCard({
  pool,
  freshness,
  selectedEndpointId,
  highlightedIdentityId = null,
  onSelectEndpoint,
  onRequestDelete,
}: PoolCardProps) {
  const tone = computeStatusTone(pool.status, pool.slots.active_count)
  const entries = poolEndpointEntries(pool)

  return (
    <div className="group/pool rounded-lg border border-line bg-bg-secondary/50 p-3">
      <div className="flex w-full items-center gap-2 text-left">
        <span
          className={`shrink-0 ${statusDotClass(tone)}`}
          title={statusTooltip(tone, freshness)}
        />
        <span className="truncate font-mono text-[13px] tracking-tight text-fg">
          {pool.scope} / {pool.name}
        </span>
        <span className="shrink-0 font-mono text-[13px] tracking-tight text-fg-subtle">
          {poolSlotsLabel(pool.slots)}
        </span>
        <span className="ml-auto grid shrink-0 items-center justify-items-end">
          {pool.connected_authoring_daemon_count > 0 && (
            <span className="col-start-1 row-start-1 group-hover/pool:invisible group-focus-within/pool:invisible">
              <ConnectionIndicator count={pool.connected_authoring_daemon_count} />
            </span>
          )}
          <button
            type="button"
            aria-label={`Delete pool ${pool.scope} / ${pool.name}`}
            title="Delete pool"
            className="pointer-events-none col-start-1 row-start-1 rounded p-1 text-fg-muted opacity-0 hover:bg-bg-hover hover:text-error group-hover/pool:pointer-events-auto group-hover/pool:opacity-100 group-focus-within/pool:pointer-events-auto group-focus-within/pool:opacity-100 focus:pointer-events-auto focus:opacity-100"
            onClick={() => onRequestDelete(pool)}
          >
            <Trash2 className="h-3.5 w-3.5" />
          </button>
        </span>
      </div>

      {entries.length > 0 && (
        <div className="mt-2 grid gap-2 sm:grid-cols-2">
          {entries.map(({ endpoint, key }) => (
            <SessionCard
              key={key}
              endpoint={endpoint}
              isSelected={selectedEndpointId === key}
              isIdentityHighlighted={
                highlightedIdentityId !== null &&
                highlightedIdentityId === endpoint.compute_identity_id
              }
              onSelect={() => onSelectEndpoint(key)}
              freshness={freshness}
            />
          ))}
        </div>
      )}
    </div>
  )
}
