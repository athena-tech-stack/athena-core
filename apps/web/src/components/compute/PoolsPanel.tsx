import LoadingSpinner from '@athena/frontend/LoadingSpinner'
import { useEffect, useState } from 'react'
import { Boxes, Trash2 } from 'lucide-react'
import { formatApiErrorMessage } from '@/api/client'
import {
  useComputePoolRetirementReadiness,
  useComputeSummary,
  useDeleteComputePool,
} from '@/api/hooks/compute'
import { HomePanelShell, HomePanelSkeleton } from '@/components/HomePanelShell'
import CollectionState from '@/components/ui/CollectionState'
import type { ComputePool } from '@/types'
import StandardDialog from '../ui/StandardDialog'
import { PoolCard } from './PoolCard'

interface PoolsPanelProps {
  labId: string
  /** Lifted selection key — the compute endpoint id. */
  selectedEndpointId: string | null
  /** Compute identity selected in the identities section; highlights its endpoints. */
  highlightedIdentityId?: string | null
  /** Called with the clicked key; the owner decides toggle/deselect semantics. */
  onSelectEndpoint: (endpointId: string) => void
}

function DeletePoolDialog({
  labId,
  pool,
  onClose,
}: {
  labId: string
  pool: ComputePool | null
  onClose: () => void
}) {
  const remove = useDeleteComputePool(labId)
  const readiness = useComputePoolRetirementReadiness(labId, pool?.id ?? null, {
    enabled: pool !== null,
  })
  const [deleteError, setDeleteError] = useState<string | null>(null)

  useEffect(() => {
    setDeleteError(null)
  }, [pool?.id])

  const close = () => {
    if (remove.isPending) return
    setDeleteError(null)
    onClose()
  }

  const confirm = async () => {
    if (!pool || readiness.isLoading || readiness.data?.can_retire !== true) return
    setDeleteError(null)
    try {
      await remove.mutateAsync(pool.id)
      onClose()
    } catch (error) {
      setDeleteError(formatApiErrorMessage(error, 'Failed to delete compute pool.'))
      void readiness.refetch()
    }
  }

  const workBlocker = readiness.data && readiness.data.active_or_queued_attempt_count > 0
    ? `Finish or cancel ${readiness.data.active_or_queued_attempt_count} active or queued ${
        readiness.data.active_or_queued_attempt_count === 1 ? 'attempt' : 'attempts'
      }.`
    : null
  const capacityBlocker = readiness.data && readiness.data.active_endpoint_count > 0
    ? `Stop ${readiness.data.active_endpoint_count} connected compute ${
        readiness.data.active_endpoint_count === 1 ? 'endpoint' : 'endpoints'
      } first.`
    : null
  const canDelete = readiness.data?.can_retire === true
  const poolLabel = pool ? `${pool.scope} / ${pool.name}` : ''

  return (
    <StandardDialog
      open={pool !== null}
      role="alertdialog"
      tone="danger"
      size="lg"
      icon={<Trash2 className="h-4 w-4" />}
      title="Delete pool?"
      description="This permanently deletes the pool. Existing runs are unchanged."
      onClose={close}
      footer={(
        <>
          <button type="button" className="btn-ghost btn-sm" onClick={close} disabled={remove.isPending}>
            Cancel
          </button>
          <button
            type="button"
            className="btn-danger btn-sm"
            onClick={() => { void confirm() }}
            disabled={remove.isPending || pool === null || readiness.isLoading || !canDelete}
          >
            {remove.isPending ? 'Deleting…' : 'Delete pool'}
          </button>
        </>
      )}
    >
      <div className="space-y-2">
        <p className="truncate text-sm font-medium text-fg" title={poolLabel || undefined}>
          {poolLabel}
        </p>
        {readiness.isLoading ? (
          <LoadingSpinner label="Checking whether this pool can be deleted" />
        ) : !canDelete ? (
          <>
            {workBlocker && <p className="text-sm text-fg-muted">{workBlocker}</p>}
            {capacityBlocker && (
              <p className="text-sm text-fg-muted">{capacityBlocker}</p>
            )}
          </>
        ) : null}
        {deleteError && <p className="text-xs text-error">{deleteError}</p>}
      </div>
    </StandardDialog>
  )
}

/**
 * Top-level "Pools" Home section: always-expanded per-pool cards with runner
 * endpoint selection. Shares the Workspaces panel chrome (bordered container
 * with an in-panel icon + title header).
 */
export function PoolsPanel({
  labId,
  selectedEndpointId,
  highlightedIdentityId = null,
  onSelectEndpoint,
}: PoolsPanelProps) {
  const summaryQuery = useComputeSummary(labId)
  const { data, isLoading, isError } = summaryQuery
  const [deleteTarget, setDeleteTarget] = useState<ComputePool | null>(null)

  if (isLoading && !data) {
    return <HomePanelSkeleton />
  }

  if (isError && !data) {
    return (
      <HomePanelShell title="Pools" icon={Boxes}>
        <CollectionState
          kind="error"
          title="Unable to load compute pools."
          onRetry={() => summaryQuery.refetch()}
        />
      </HomePanelShell>
    )
  }

  const pools = data?.pools ?? []
  const freshness = data?.freshness ?? null

  return (
    <HomePanelShell title="Pools" icon={Boxes}>
      {pools.length > 0 ? (
        <div className="space-y-3">
          {pools.map((pool) => (
            <PoolCard
              key={pool.id}
              pool={pool}
              freshness={freshness}
              selectedEndpointId={selectedEndpointId}
              highlightedIdentityId={highlightedIdentityId}
              onSelectEndpoint={onSelectEndpoint}
              onRequestDelete={setDeleteTarget}
            />
          ))}
        </div>
      ) : (
        <p className="py-2 text-center text-sm text-fg-muted">
          No active compute pools — create an identity to make a named pool.
        </p>
      )}
      <DeletePoolDialog
        labId={labId}
        pool={deleteTarget}
        onClose={() => setDeleteTarget(null)}
      />
    </HomePanelShell>
  )
}
