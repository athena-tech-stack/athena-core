import { useMemo, useState } from 'react'
import { KeyRound, Plus, Server, Terminal, Trash2 } from 'lucide-react'

import { formatApiErrorMessage } from '@/api/client'
import { useComputeIdentities, useRevokeComputeIdentity } from '@/api/hooks/compute'
import type { ComputeIdentity, ComputePool } from '@/types'
import CenteredLoader from '../ui/CenteredLoader'
import CollectionState from '../ui/CollectionState'
import StandardDialog from '../ui/StandardDialog'
import { PanelItemRow } from '../ui/PanelItemRow'
import { PanelSectionHeader } from '../ui/PanelSection'
import { AddComputeIdentityDialog } from './AddComputeIdentityDialog'
import { ComputeEnrollmentCommands } from './ComputeEnrollmentCommands'
import { RotateIdentityTokenDialog } from './RotateIdentityTokenDialog'

interface IdentityEndpointCounts {
  live: number
}

function RevokeIdentityDialog({
  labId,
  identity,
  endpointCounts,
  open,
  onClose,
}: {
  labId: string
  identity: ComputeIdentity
  endpointCounts: IdentityEndpointCounts
  open: boolean
  onClose: () => void
}) {
  const revokeMutation = useRevokeComputeIdentity(labId)
  const [revokeError, setRevokeError] = useState<string | null>(null)

  const close = () => {
    if (revokeMutation.isPending) return
    setRevokeError(null)
    onClose()
  }

  const revokeIdentity = async () => {
    setRevokeError(null)
    try {
      await revokeMutation.mutateAsync(identity.id)
      onClose()
    } catch (error) {
      setRevokeError(formatApiErrorMessage(error, 'Failed to revoke compute identity.'))
    }
  }

  return (
    <StandardDialog
      open={open}
      role="alertdialog"
      tone="danger"
      size="lg"
      icon={<Trash2 className="h-4 w-4" />}
      title="Revoke compute identity?"
      description="Endpoints enrolled through this identity will stop accepting work."
      onClose={close}
      footer={(
        <>
          <button type="button" className="btn-ghost btn-sm" onClick={close}>Cancel</button>
          <button
            type="button"
            className="btn-danger btn-sm"
            onClick={() => { void revokeIdentity() }}
            disabled={revokeMutation.isPending}
          >
            {revokeMutation.isPending ? 'Revoking…' : 'Revoke identity'}
          </button>
        </>
      )}
    >
      <div className="space-y-3">
        <p className="truncate text-sm font-medium text-fg" title={identity.name}>
          {identity.name}
        </p>
        {endpointCounts.live > 0 && (
          <p className="text-sm text-warning">
            This identity has {endpointCounts.live} live endpoint
            {endpointCounts.live === 1 ? '' : 's'} right now.
          </p>
        )}
        {revokeError && <p className="text-xs text-error">{revokeError}</p>}
      </div>
    </StandardDialog>
  )
}

function ConnectIdentityDialog({
  identity,
  open,
  onClose,
}: {
  identity: ComputeIdentity
  open: boolean
  onClose: () => void
}) {
  return (
    <StandardDialog
      open={open}
      tone="athena"
      size="xl"
      icon={<Terminal className="h-4 w-4" />}
      title={`Enroll with ${identity.name}`}
      onClose={onClose}
      footer={<button type="button" className="btn-secondary btn-sm" onClick={onClose}>Done</button>}
    >
      <div className="space-y-3">
        <ComputeEnrollmentCommands
          computeToken="<compute_token>"
          daemonEnabled={identity.daemon_enabled}
          backends={identity.allowed_backends}
        />
      </div>
    </StandardDialog>
  )
}

function ComputeIdentityItem({
  labId,
  identity,
  endpointCounts,
  poolLabel,
  isSelected,
  onSelect,
}: {
  labId: string
  identity: ComputeIdentity
  endpointCounts: IdentityEndpointCounts
  poolLabel: string | null
  isSelected: boolean
  onSelect: () => void
}) {
  const [connectOpen, setConnectOpen] = useState(false)
  const [rotateOpen, setRotateOpen] = useState(false)
  const [revokeOpen, setRevokeOpen] = useState(false)
  const details = [
    poolLabel,
    identity.daemon_enabled && 'daemon',
    ...identity.allowed_backends,
    `${endpointCounts.live} live`,
    identity.status !== 'active' && identity.status,
  ].filter(Boolean).join(' · ')

  return (
    <PanelItemRow
      icon={<Server className="h-4 w-4 text-fg-muted" />}
      title={identity.name}
      metadata={<span className="font-mono">{details}</span>}
      selected={isSelected}
      onSelect={onSelect}
      ariaPressed={isSelected}
      selectAriaLabel={`${isSelected ? 'Deselect' : 'Select'} compute identity ${identity.name}`}
      actions={identity.status === 'active' ? (
        <>
          {identity.permissions.can_rotate_token && (
            <>
              <button
                type="button"
                onClick={() => setConnectOpen(true)}
                className="btn-ghost btn-icon btn-sm"
                title="Enroll endpoint"
                aria-label={`Enroll endpoint with ${identity.name}`}
              >
                <Terminal className="w-4 h-4" />
              </button>
              <button
                type="button"
                onClick={() => setRotateOpen(true)}
                className="btn-ghost btn-icon btn-sm"
                title="Rotate token"
                aria-label={`Rotate token for ${identity.name}`}
              >
                <KeyRound className="w-4 h-4" />
              </button>
            </>
          )}
          {identity.permissions.can_revoke && (
            <button
              type="button"
              onClick={() => setRevokeOpen(true)}
              className="btn-ghost btn-icon btn-sm text-error hover:bg-error/10"
              title="Revoke identity"
              aria-label={`Revoke compute identity ${identity.name}`}
            >
              <Trash2 className="w-4 h-4" />
            </button>
          )}
        </>
      ) : undefined}
    >
      <ConnectIdentityDialog identity={identity} open={connectOpen} onClose={() => setConnectOpen(false)} />
      <RotateIdentityTokenDialog
        labId={labId}
        identity={identity}
        open={rotateOpen}
        onClose={() => setRotateOpen(false)}
      />
      <RevokeIdentityDialog
        labId={labId}
        identity={identity}
        endpointCounts={endpointCounts}
        open={revokeOpen}
        onClose={() => setRevokeOpen(false)}
      />
    </PanelItemRow>
  )
}

interface ComputeIdentitiesSectionProps {
  labId: string
  pools: ComputePool[]
  selectedIdentityId?: string | null
  onSelectIdentity?: (identityId: string) => void
}

/** Durable identity/token management, separate from live endpoint tiles. */
export function ComputeIdentitiesSection({
  labId,
  pools,
  selectedIdentityId = null,
  onSelectIdentity,
}: ComputeIdentitiesSectionProps) {
  const identitiesQuery = useComputeIdentities(labId)
  const { data, isLoading, isError } = identitiesQuery
  const [addOpen, setAddOpen] = useState(false)
  const identities = data?.identities ?? []
  const hasIdentitySnapshot = data !== undefined
  const poolLabelById = useMemo(
    () => new Map(pools.map((pool) => [pool.id, `${pool.scope} / ${pool.name}`])),
    [pools],
  )
  const countsByIdentity = useMemo(() => {
    const counts = new Map<string, IdentityEndpointCounts>()
    for (const pool of pools) {
      for (const endpoint of pool.endpoints) {
        if (!endpoint.compute_identity_id) continue
        const countsForIdentity = counts.get(endpoint.compute_identity_id) ?? { live: 0 }
        if (endpoint.status === 'live') countsForIdentity.live += 1
        counts.set(endpoint.compute_identity_id, countsForIdentity)
      }
    }
    return counts
  }, [pools])

  return (
    <div className="space-y-6">
      <PanelSectionHeader
        title="Compute identities"
        description="Your private credentials for enrolling endpoints into a compute pool."
        icon={<Server className="w-5 h-5" />}
        action={data?.permissions.can_create_identity ? (
          <button
            type="button"
            onClick={() => setAddOpen(true)}
            className="btn-primary btn-sm shrink-0 whitespace-nowrap"
          >
            <Plus className="h-3.5 w-3.5" />
            Create identity
          </button>
        ) : undefined}
      />

      {isLoading && !hasIdentitySnapshot ? (
        <CenteredLoader className="min-h-32" label="Loading compute identities" />
      ) : isError && !hasIdentitySnapshot ? (
        <CollectionState
          kind="error"
          title="Unable to load compute identities."
          onRetry={() => identitiesQuery.refetch()}
        />
      ) : identities.length === 0 ? (
        <CollectionState
          kind="empty"
          icon={Server}
          title="No compute identities configured."
          description="Create an identity to enroll repository daemons or runner endpoints."
        />
      ) : (
        <div className="space-y-2">
          {identities.map((identity) => (
            <ComputeIdentityItem
              key={identity.id}
              labId={labId}
              identity={identity}
              endpointCounts={countsByIdentity.get(identity.id) ?? { live: 0 }}
              poolLabel={poolLabelById.get(identity.compute_pool_id) ?? null}
              isSelected={selectedIdentityId === identity.id}
              onSelect={() => onSelectIdentity?.(identity.id)}
            />
          ))}
        </div>
      )}

      <AddComputeIdentityDialog
        labId={labId}
        pools={pools}
        open={addOpen}
        onClose={() => setAddOpen(false)}
      />
    </div>
  )
}
