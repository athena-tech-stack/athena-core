import type { KeyboardEvent } from 'react'
import type { ComputeEndpoint, ComputeFreshness } from '@/types'
import { relativeTime } from '@/utils/time'
import { SELECTED_CHECKOUT_SURFACE_CLASS } from '../sessionCheckout'
import { computeStatusTone, statusDotClass, statusTooltip } from './computeStatus'

/** Preserve the established checkout-card selected treatment for endpoint tiles. */
function endpointBoxClass(isSelected: boolean, isIdentityHighlighted: boolean): string {
  if (isSelected || isIdentityHighlighted) {
    return SELECTED_CHECKOUT_SURFACE_CLASS
  }
  return 'border-line bg-bg/50 hover:border-line-hover'
}

function capacityLabel(active: number, limit: number | null): string {
  return `${active}/${limit ?? '∞'}`
}

function endpointIdentity(endpoint: ComputeEndpoint): string {
  if (endpoint.compute_identity_name) return endpoint.compute_identity_name
  return endpoint.kind === 'daemon' ? 'via athena sync' : 'interactive enrollment'
}

interface SessionCardProps {
  endpoint: ComputeEndpoint
  isSelected: boolean
  isIdentityHighlighted?: boolean
  onSelect: () => void
  freshness?: ComputeFreshness | null
}

/**
 * Existing checkout-style tile, now representing one endpoint process. Backend
 * rows keep their lane capacity adjacent to the corresponding backend name.
 */
export function SessionCard({
  endpoint,
  isSelected,
  isIdentityHighlighted = false,
  onSelect,
  freshness,
}: SessionCardProps) {
  const tone = computeStatusTone(endpoint.status, endpoint.active_count)
  const backends = endpoint.backends
  const provenance = endpoint.status === 'disconnected'
    ? `last seen ${relativeTime(endpoint.last_heartbeat_at)}`
    : relativeTime(endpoint.last_heartbeat_at)
  const identity = (
    <span
      className="block max-w-40 truncate text-right font-mono text-[10px] text-fg-subtle"
      title={endpoint.compute_identity_name ?? undefined}
    >
      {endpointIdentity(endpoint)}
    </span>
  )

  const handleKeyDown = (event: KeyboardEvent<HTMLDivElement>) => {
    if (event.key !== 'Enter' && event.key !== ' ') return
    event.preventDefault()
    onSelect()
  }

  return (
    <div
      role="button"
      tabIndex={0}
      aria-pressed={isSelected}
      aria-label={`${isSelected ? 'Deselect' : 'Select'} compute endpoint ${endpoint.name}`}
      onClick={onSelect}
      onKeyDown={handleKeyDown}
      className={`cursor-pointer rounded-md border px-2.5 py-2 transition-colors ${endpointBoxClass(
        isSelected,
        isIdentityHighlighted,
      )} ${endpoint.status === 'disconnected' ? 'opacity-70' : ''}`}
    >
      <div className="flex min-w-0 items-center gap-2">
        <span
          className={`shrink-0 ${statusDotClass(tone)}`}
          title={statusTooltip(tone, freshness)}
        />
        <span className="min-w-0 truncate text-[10px] uppercase tracking-wide text-fg-subtle">
          {endpoint.name}
        </span>
        <span className="relative top-px shrink-0 font-mono text-[10px] text-fg-subtle">
          {capacityLabel(endpoint.active_count, endpoint.limit)}
        </span>
        <span className="ml-auto shrink-0 text-[10px] text-fg-subtle">
          {provenance}
        </span>
      </div>
      {backends.length > 0 ? (
        <div className="mt-1 flex min-w-0 items-center gap-2 text-xs">
          <div className="flex min-w-0 flex-wrap items-center gap-x-3 gap-y-0.5">
            {backends.map((backend) => (
              <div key={backend.id} className="flex items-center gap-1.5">
                <span className="shrink-0 font-mono text-athena-400">
                  {backend.backend}
                </span>
                <span className="shrink-0 font-mono text-[10px] text-fg-subtle">
                  {capacityLabel(backend.active_count, backend.limit)}
                </span>
              </div>
            ))}
          </div>
          <div className="ml-auto min-w-0">{identity}</div>
        </div>
      ) : (
        <div className="mt-1 flex min-w-0 justify-end text-[10px]">
          {identity}
        </div>
      )}
    </div>
  )
}
