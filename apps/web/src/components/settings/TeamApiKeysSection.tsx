import { useId, useMemo, useState } from 'react'
import { KeyRound, Plus, Trash2 } from 'lucide-react'
import {
  useCreateTeamApiCredential,
  useRevokeTeamApiCredential,
  useTeamApiCredentials,
  useTeamRoles,
} from '@/api/hooks/rbac'
import { OneTimeTokenBlock } from '@/components/compute/OneTimeTokenBlock'
import {
  CREDENTIAL_EXPIRY_OPTIONS,
  credentialExpiryDateFromPreset,
  formatCredentialMetadata,
} from '@/components/settings/ScopedCredentialParts'
import CenteredLoader from '@/components/ui/CenteredLoader'
import CollectionState from '@/components/ui/CollectionState'
import DialogSelect from '@/components/ui/DialogSelect'
import { PanelItemChip, PanelItemRow } from '@/components/ui/PanelItemRow'
import StandardDialog from '@/components/ui/StandardDialog'
import type { CreatedApiCredential } from '@/types'
import { buildTeamRoleOptions, decodeTeamRoleRef } from '@/utils/roleRef'

export function TeamApiKeysSection({
  teamId,
  canManage,
}: {
  teamId: string
  canManage: boolean
}) {
  const formId = useId()
  const nameInputId = useId()
  const roleSelectId = useId()
  const expirySelectId = useId()

  const credentialsQuery = useTeamApiCredentials(teamId)
  const { data, isLoading, error: loadError } = credentialsQuery
  const { data: teamRolesData } = useTeamRoles(teamId, canManage)
  const createKey = useCreateTeamApiCredential(teamId)
  const revokeKey = useRevokeTeamApiCredential(teamId)

  const [dialogOpen, setDialogOpen] = useState(false)
  const [name, setName] = useState('')
  const [roleValue, setRoleValue] = useState('built_in:member')
  const [expiry, setExpiry] = useState('90')
  const [created, setCreated] = useState<CreatedApiCredential | null>(null)
  const [submitError, setSubmitError] = useState<string | null>(null)

  const roleOptions = useMemo(
    () => buildTeamRoleOptions(teamRolesData?.custom_roles ?? []),
    [teamRolesData?.custom_roles],
  )
  const credentials = (data?.credentials ?? []).filter((item) => !item.revoked_at)

  const openCreateDialog = () => {
    setName('')
    setRoleValue('built_in:member')
    setExpiry('90')
    setCreated(null)
    setSubmitError(null)
    setDialogOpen(true)
  }

  const closeDialog = () => {
    if (createKey.isPending) return
    setDialogOpen(false)
    setCreated(null)
    setSubmitError(null)
  }

  const handleCreate = async (event: React.FormEvent) => {
    event.preventDefault()
    if (!name.trim() || !canManage) return
    setSubmitError(null)
    try {
      const result = await createKey.mutateAsync({
        name: name.trim(),
        role: decodeTeamRoleRef(roleValue),
        expires_at: credentialExpiryDateFromPreset(expiry),
      })
      setCreated(result)
      setName('')
    } catch (err) {
      setSubmitError((err as Error).message || 'Failed to create Team API key')
    }
  }

  return (
    <div className="space-y-4">
      <div className="flex items-start justify-between gap-4">
        <p className="text-sm text-fg-muted">
          Team-scoped keys (<code className="font-mono text-fg">ath_team_...</code>) for applications and automation via the Python SDK.
        </p>
        {canManage ? (
          <button
            type="button"
            className="btn-primary btn-sm flex shrink-0 items-center gap-1.5"
            onClick={openCreateDialog}
          >
            <Plus className="h-3.5 w-3.5" /> Create key
          </button>
        ) : null}
      </div>

      {isLoading && data === undefined ? (
        <CenteredLoader className="min-h-40" />
      ) : loadError && data === undefined ? (
        <CollectionState
          kind="error"
          title="Failed to load Team API keys."
          description={loadError instanceof Error && loadError.message ? loadError.message : undefined}
          onRetry={() => credentialsQuery.refetch()}
        />
      ) : credentials.length === 0 ? (
        <CollectionState kind="empty" icon={KeyRound} title="No active Team API keys." />
      ) : (
        <div className="space-y-2">
          {credentials.map((cred) => (
            <PanelItemRow
              key={cred.id}
              icon={<KeyRound className="h-4 w-4 text-fg-muted" />}
              title={(
                <span className="inline-flex flex-wrap items-center gap-2">
                  <span>{cred.name}</span>
                  <PanelItemChip>{cred.team_role_name ?? 'member'}</PanelItemChip>
                </span>
              )}
              metadata={formatCredentialMetadata(cred)}
              actions={canManage ? (
                <button
                  type="button"
                  onClick={() => revokeKey.mutate(cred.id)}
                  disabled={revokeKey.isPending}
                  className="btn-ghost btn-icon btn-sm text-error hover:bg-error/10 disabled:opacity-50"
                  aria-label={`Revoke Team API key ${cred.name}`}
                >
                  <Trash2 className="h-4 w-4" />
                </button>
              ) : undefined}
            />
          ))}
        </div>
      )}

      <StandardDialog
        open={dialogOpen}
        onClose={closeDialog}
        title={created ? 'Team API key created' : 'Create Team API key'}
        description={
          created
            ? 'Copy this key now — it will not be shown again.'
            : 'Issue a team-scoped key for applications and automation.'
        }
        size="md"
        footer={created ? (
          <button type="button" className="btn-primary btn-sm" onClick={closeDialog}>
            Done
          </button>
        ) : (
          <>
            <button type="button" className="btn-secondary btn-sm" disabled={createKey.isPending} onClick={closeDialog}>
              Cancel
            </button>
            <button
              type="submit"
              form={formId}
              className="btn-primary btn-sm"
              disabled={!name.trim() || createKey.isPending}
            >
              {createKey.isPending ? 'Creating...' : 'Create key'}
            </button>
          </>
        )}
      >
        {created ? (
          <OneTimeTokenBlock token={created.token} label="Copy key" />
        ) : (
          <form id={formId} onSubmit={handleCreate} className="space-y-4">
            <div>
              <label htmlFor={nameInputId} className="mb-1 block text-sm text-fg-muted">
                Key name
              </label>
              <input
                id={nameInputId}
                type="text"
                value={name}
                onChange={(event) => setName(event.target.value)}
                placeholder="e.g. Platform Orchestrator"
                className="input"
                autoFocus
              />
            </div>

            <div className="grid grid-cols-1 gap-3 sm:grid-cols-2">
              <div>
                <label htmlFor={roleSelectId} className="mb-1 block text-sm text-fg-muted">
                  Team role
                </label>
                <DialogSelect
                  id={roleSelectId}
                  value={roleValue}
                  options={roleOptions}
                  onChange={setRoleValue}
                />
              </div>

              <div>
                <label htmlFor={expirySelectId} className="mb-1 block text-sm text-fg-muted">
                  Expiration
                </label>
                <DialogSelect
                  id={expirySelectId}
                  value={expiry}
                  options={CREDENTIAL_EXPIRY_OPTIONS}
                  onChange={setExpiry}
                />
              </div>
            </div>

            {submitError ? (
              <div className="rounded-lg border border-error/30 bg-error/10 px-3 py-2 text-xs text-error">
                {submitError}
              </div>
            ) : null}
          </form>
        )}
      </StandardDialog>
    </div>
  )
}
