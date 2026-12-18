import { useId, useMemo, useState, type ReactNode } from 'react'
import { useMutation, useQueryClient } from '@tanstack/react-query'
import {
  KeyRound,
  Plug,
  Plus,
  Settings,
  Shield,
  Trash2,
  User,
  Users,
} from 'lucide-react'
import { useNavigate } from 'react-router-dom'
import { api } from '@/api/client'
import { OneTimeTokenBlock } from '@/components/compute/OneTimeTokenBlock'
import { RolesCatalogSection } from '@/components/settings/RolesCatalogSection'
import {
  CREDENTIAL_EXPIRY_OPTIONS as EXPIRY_OPTIONS,
  credentialExpiryDateFromPreset as expiryDateFromPreset,
} from '@/components/settings/ScopedCredentialParts'
import {
  useCreateLabApiCredential,
  useCreateLabRole,
  useDeleteLabRole,
  useLabAccess,
  useLabApiCredentials,
  useLabRoles,
  useRemoveLabMember,
  useRevokeLabApiCredential,
  useUpdateLabDefaultTeamRole,
  useUpdateLabRole,
  useUpsertLabMember,
} from '@/api/hooks/rbac'
import CenteredLoader from '@/components/ui/CenteredLoader'
import DialogSelect, { type DialogSelectOption } from '@/components/ui/DialogSelect'
import CollectionState from '@/components/ui/CollectionState'
import { PanelItemRow } from '@/components/ui/PanelItemRow'
import { PanelSection, PanelSectionHeader } from '@/components/ui/PanelSection'
import StandardDialog from '@/components/ui/StandardDialog'
import type {
  BuiltInLabRoleName,
  BuiltInLabRoleProjection,
  CreatedApiCredential,
  CustomLabRoleRecord,
  Lab,
  LabActionCatalogItem,
} from '@/types'
import {
  buildLabRoleOptions as buildRoleOptions,
  decodeLabRoleRef as decodeRoleRef,
  encodeLabRoleRef as encodeRoleRef,
} from '@/utils/roleRef'
import { labSettingsSections } from './labSettingsSections'

const FIELD_CLASS =
  'w-full rounded border border-line bg-bg px-3 py-2 text-sm text-fg placeholder:text-fg-subtle outline-none transition-colors focus:border-athena-400 disabled:opacity-50'

export function LabSettingsPanel({ lab }: { lab: Lab }) {
  const sections = labSettingsSections(lab.capabilities)
  const roles = useLabRoles(lab.id, sections.roles)
  const builtInRoles = roles.data?.built_in_roles ?? []
  const customRoles = roles.data?.custom_roles ?? []
  const canManageCredentials = lab.capabilities.can_manage_api_credentials === true

  return (
    <div>
      {sections.general && (
        <PanelSection aria-label="Lab details">
          <GeneralSection lab={lab} canUpdate={lab.capabilities.can_update_lab} />
        </PanelSection>
      )}
      {sections.access && (
        <PanelSection aria-label="Access">
          <AccessSection labId={lab.id} canManage={lab.capabilities.can_manage_access} customRoles={customRoles} />
        </PanelSection>
      )}
      {sections.roles && (
        <PanelSection aria-label="Roles">
          {roles.isPending ? <CenteredLoader className="min-h-24" /> : roles.isError ? (
            <CollectionState kind="error" title="Could not load roles." onRetry={() => roles.refetch()} />
          ) : (
            <RolesSection labId={lab.id} canManage={lab.capabilities.can_manage_roles}
              builtInRoles={builtInRoles} customRoles={customRoles} actionCatalog={roles.data.action_catalog} />
          )}
        </PanelSection>
      )}
      {sections.credentials && (['lab_api_key', 'lab_mcp'] as const).map((kind, index) => (
        <PanelSection
          key={kind}
          aria-label={kind === 'lab_mcp' ? 'MCP connections' : 'API keys'}
          bordered={index === 0 || sections.deletion}
        >
          <CredentialsSection labId={lab.id} kind={kind} canManage={canManageCredentials}
            builtInRoles={builtInRoles} customRoles={customRoles} />
        </PanelSection>
      ))}
      {sections.deletion && (
        <PanelSection aria-label="Delete lab" bordered={false}>
          <DeleteLabSection lab={lab} />
        </PanelSection>
      )}
    </div>
  )
}

function AccessRoleControls({ children, action }: { children: ReactNode; action?: ReactNode }) {
  return (
    <div className="grid grid-cols-[14rem_2rem] items-center gap-2">
      <div className="min-w-0">{children}</div>
      <div className="flex justify-center">{action}</div>
    </div>
  )
}

function AccessSection({
  labId,
  canManage,
  customRoles,
}: {
  labId: string
  canManage: boolean
  customRoles: CustomLabRoleRecord[]
}) {
  const defaultRoleId = useId()
  const memberSelectId = useId()
  const memberRoleSelectId = useId()

  const accessQuery = useLabAccess(labId)
  const access = accessQuery.data
  const updateDefault = useUpdateLabDefaultTeamRole(labId)
  const upsertMember = useUpsertLabMember(labId)
  const removeMember = useRemoveLabMember(labId)

  const [addOpen, setAddOpen] = useState(false)
  const [selectedUserId, setSelectedUserId] = useState('')
  const [selectedRole, setSelectedRole] = useState('built_in:editor')
  const [error, setError] = useState<string | null>(null)

  const defaultRoleOptions = useMemo(() => buildRoleOptions(customRoles, true), [customRoles])
  const memberRoleOptions = useMemo(() => buildRoleOptions(customRoles, false), [customRoles])

  if (accessQuery.isError) {
    return <CollectionState kind="error" title="Could not load member access." onRetry={() => accessQuery.refetch()} />
  }
  if (!access) {
    return <CenteredLoader className="min-h-48" />
  }

  const explicitIds = new Set(access.explicit_members.map((m) => m.user_id))
  const teamAdmins = access.team_members.filter((m) => m.has_implicit_lab_access)
  const addableMembers = access.team_members.filter(
    (m) => !m.has_implicit_lab_access && !explicitIds.has(m.user_id),
  )
  const addableMemberOptions: DialogSelectOption[] = addableMembers.map((member) => ({
    value: member.user_id,
    label: member.display_name ? `${member.display_name} (${member.email})` : member.email,
  }))
  const nonAdminExplicitMembers = access.explicit_members.filter(
    (member) => !teamAdmins.some((admin) => admin.user_id === member.user_id),
  )

  const handleDefaultChange = async (value: string) => {
    setError(null)
    try {
      await updateDefault.mutateAsync(decodeRoleRef(value))
    } catch (err) {
      setError((err as Error).message || 'Failed to update default team access')
    }
  }

  const handleAddMember = async () => {
    const role = decodeRoleRef(selectedRole)
    if (!selectedUserId || !role) return
    setError(null)
    try {
      await upsertMember.mutateAsync({ userId: selectedUserId, role })
      setSelectedUserId('')
      setAddOpen(false)
    } catch (err) {
      setError((err as Error).message || 'Failed to add member override')
    }
  }

  return (
    <div className="space-y-4">
      <PanelSectionHeader
        title="Access"
        description="Control the default role for teammates and grant individual member overrides."
        icon={<Users className="h-5 w-5" />}
        action={canManage && addableMemberOptions.length > 0 ? (
          <button
            type="button"
            onClick={() => {
              setError(null)
              setSelectedUserId('')
              setSelectedRole('built_in:editor')
              setAddOpen(true)
            }}
            className="btn-primary btn-sm flex items-center gap-1.5"
          >
            <Plus className="h-3.5 w-3.5" />
            Add member
          </button>
        ) : undefined}
      />

      {error ? <p role="alert" className="text-xs text-error">{error}</p> : null}

      <div className="space-y-2">
        <PanelItemRow
          icon={<Users className="h-4 w-4 text-fg-muted" />}
          title="Default team access"
          metadata="Role inherited by team members without an explicit override"
          actions={(
            <AccessRoleControls>
              {canManage ? <DialogSelect
                id={defaultRoleId}
                disabled={updateDefault.isPending}
                value={encodeRoleRef(access.default_team_role)}
                options={defaultRoleOptions}
                onChange={handleDefaultChange}
              /> : <span className="text-sm text-fg">{access.default_team_role_name ?? 'No access'}</span>}
            </AccessRoleControls>
          )}
        />

        {teamAdmins.map((admin) => (
          <PanelItemRow
            key={admin.user_id}
            icon={<User className="h-4 w-4 text-fg-muted" />}
            title={admin.display_name || admin.email}
            metadata={admin.email}
            actions={(
              <AccessRoleControls>
                <div title="Team admins always have lab admin access">
                  <DialogSelect
                    id={`team-admin-role-${admin.user_id}`}
                    disabled
                    value="team_admin"
                    options={[{ value: 'team_admin', label: 'Admin' }]}
                    onChange={() => {}}
                  />
                </div>
              </AccessRoleControls>
            )}
          />
        ))}

        {nonAdminExplicitMembers.map((member) => (
          <PanelItemRow
            key={member.user_id}
            icon={<User className="h-4 w-4 text-fg-muted" />}
            title={member.display_name || member.email}
            metadata={member.email}
            actions={(
              <AccessRoleControls
                action={canManage ? (
                  <button
                    type="button"
                    aria-label={`Remove ${member.display_name || member.email}`}
                    title="Remove override and use the default role"
                    onClick={() => removeMember.mutate(member.user_id)}
                    className="btn-ghost btn-icon btn-sm text-error hover:bg-error/10"
                  >
                    <Trash2 className="h-4 w-4" />
                  </button>
                ) : undefined}
              >
                {canManage ? <DialogSelect
                  id={`member-role-${member.user_id}`}
                  disabled={upsertMember.isPending}
                  value={encodeRoleRef(member.role)}
                  options={memberRoleOptions}
                  onChange={(nextVal) => {
                    const nextRole = decodeRoleRef(nextVal)
                    if (nextRole) {
                      upsertMember.mutate({ userId: member.user_id, role: nextRole })
                    }
                  }}
                /> : <span className="text-sm text-fg">{member.role_name}</span>}
              </AccessRoleControls>
            )}
          />
        ))}
      </div>

      {canManage && addOpen ? (
        <StandardDialog
          title="Add member override"
          description="Assign a specific lab role to a team member."
          icon={<Users className="h-4 w-4" />}
          onClose={() => { if (!upsertMember.isPending) setAddOpen(false) }}
          footer={(
            <>
              <button
                type="button"
                className="btn-secondary btn-sm"
                disabled={upsertMember.isPending}
                onClick={() => setAddOpen(false)}
              >
                Cancel
              </button>
              <button
                type="button"
                className="btn-primary btn-sm"
                disabled={!selectedUserId || upsertMember.isPending}
                onClick={handleAddMember}
              >
                {upsertMember.isPending ? 'Adding…' : 'Add member'}
              </button>
            </>
          )}
        >
          <div className="space-y-4">
            <div>
              <label htmlFor={memberSelectId} className="mb-1.5 block text-sm text-fg-muted">
                Team member
              </label>
              <DialogSelect
                id={memberSelectId}
                value={selectedUserId || null}
                options={addableMemberOptions}
                placeholder="Select team member..."
                onChange={setSelectedUserId}
              />
            </div>
            <div>
              <label htmlFor={memberRoleSelectId} className="mb-1.5 block text-sm text-fg-muted">
                Lab role
              </label>
              <DialogSelect
                id={memberRoleSelectId}
                value={selectedRole}
                options={memberRoleOptions}
                onChange={setSelectedRole}
              />
            </div>
            {error ? <p role="alert" className="text-xs text-error">{error}</p> : null}
          </div>
        </StandardDialog>
      ) : null}
    </div>
  )
}

function RolesSection({
  labId,
  canManage,
  builtInRoles,
  customRoles,
  actionCatalog,
}: {
  labId: string
  canManage: boolean
  builtInRoles: BuiltInLabRoleProjection[]
  customRoles: CustomLabRoleRecord[]
  actionCatalog: LabActionCatalogItem[]
}) {
  const createRole = useCreateLabRole(labId)
  const updateRole = useUpdateLabRole(labId)
  const deleteRole = useDeleteLabRole(labId)
  const busy = createRole.isPending || updateRole.isPending || deleteRole.isPending

  return (
    <RolesCatalogSection
      scopeLabel="lab"
      defaultBuiltInRoleKey="viewer"
      namePlaceholder="e.g. Run operator"
      canManage={canManage}
      builtInRoles={builtInRoles}
      customRoles={customRoles}
      actionCatalog={actionCatalog}
      busy={busy}
      onCreateRole={(body) => createRole.mutateAsync(body)}
      onUpdateRole={(roleId, body) => updateRole.mutateAsync({ roleId, ...body })}
      onDeleteRole={(roleId) => deleteRole.mutateAsync(roleId)}
      header={(openCreate) => (
        <PanelSectionHeader
          title="Roles"
          description="Built-in and custom lab roles governing members, API keys, MCP connections, and managed agents."
          icon={<Shield className="h-5 w-5" />}
          action={canManage ? (
            <button type="button" className="btn-primary btn-sm flex items-center gap-1.5" onClick={openCreate}>
              <Plus className="h-3.5 w-3.5" /> Create role
            </button>
          ) : undefined}
        />
      )}
    />
  )
}

function CredentialsSection({
  labId,
  kind,
  canManage,
  builtInRoles,
  customRoles,
}: {
  labId: string
  kind: 'lab_api_key' | 'lab_mcp'
  canManage: boolean
  builtInRoles: { role: BuiltInLabRoleName; name: string; mcp_tools: string[] }[]
  customRoles: CustomLabRoleRecord[]
}) {
  const nameId = useId()
  const roleSelectId = useId()
  const expirySelectId = useId()

  const { data, isLoading, isError, refetch } = useLabApiCredentials(labId, kind)
  const createCred = useCreateLabApiCredential(labId)
  const revokeCred = useRevokeLabApiCredential(labId)

  const [createOpen, setCreateOpen] = useState(false)
  const [name, setName] = useState('')
  const [roleValue, setRoleValue] = useState('built_in:viewer')
  const [expiry, setExpiry] = useState('90')
  const [created, setCreated] = useState<CreatedApiCredential | null>(null)
  const [error, setError] = useState<string | null>(null)

  const isMcp = kind === 'lab_mcp'
  const Icon = isMcp ? Plug : KeyRound
  const credentials = (data?.credentials ?? []).filter((item) => !item.revoked_at)
  const roleOptions = useMemo(() => buildRoleOptions(customRoles, false), [customRoles])

  const previewMcpTools = useMemo(() => {
    const parsed = decodeRoleRef(roleValue)
    if (!parsed) return []
    if (parsed.kind === 'built_in') {
      return builtInRoles.find((r) => r.role === parsed.role)?.mcp_tools ?? []
    }
    return customRoles.find((r) => r.id === parsed.role_id)?.mcp_tools ?? []
  }, [roleValue, builtInRoles, customRoles])

  const resetDialog = () => {
    setCreated(null)
    setError(null)
    setName('')
    setRoleValue('built_in:viewer')
    setExpiry('90')
  }

  const handleCloseDialog = () => {
    if (createCred.isPending) return
    setCreateOpen(false)
  }

  const handleCreate = async () => {
    const role = decodeRoleRef(roleValue)
    if (!name.trim() || !role || !canManage || createCred.isPending) return
    setError(null)
    try {
      const result = await createCred.mutateAsync({
        kind,
        name: name.trim(),
        role,
        expires_at: expiryDateFromPreset(expiry),
      })
      setCreated(result)
      setName('')
    } catch (err) {
      setError((err as Error).message || 'Failed to create credential')
    }
  }

  const mcpUrl = `${window.location.origin}/mcp/labs/${labId}`

  return (
    <div className="space-y-4">
      <PanelSectionHeader
        title={isMcp ? 'MCP connections' : 'API keys'}
        description={
          isMcp
            ? 'Lab-scoped MCP bearer tokens for external coding agents bound to a lab role.'
            : 'Lab-scoped API keys for programmatic access to runs, artifacts, and resources.'
        }
        icon={<Icon className="h-5 w-5" />}
        action={canManage ? (
          <button
            type="button"
            className="btn-primary btn-sm flex items-center gap-1.5"
            onClick={() => {
              resetDialog()
              setCreateOpen(true)
            }}
          >
            <Plus className="h-3.5 w-3.5" />
            {isMcp ? 'New connection' : 'New key'}
          </button>
        ) : undefined}
      />

      {canManage ? (
        <StandardDialog
          open={createOpen}
          tone={created ? 'success' : 'athena'}
          size="lg"
          title={
            created
              ? isMcp
                ? `MCP connection ${created.credential.name} created`
                : `API key ${created.credential.name} created`
              : isMcp
                ? 'New MCP connection'
                : 'New API key'
          }
          icon={<Icon className="h-4 w-4" />}
          onClose={handleCloseDialog}
          onExited={resetDialog}
          footer={created ? (
            <button type="button" className="btn-secondary btn-sm" onClick={handleCloseDialog}>
              Done
            </button>
          ) : (
            <>
              <button
                type="button"
                className="btn-ghost btn-sm"
                disabled={createCred.isPending}
                onClick={handleCloseDialog}
              >
                Cancel
              </button>
              <button
                type="submit"
                form={nameId + '-form'}
                className="btn-primary btn-sm"
                disabled={!name.trim() || createCred.isPending}
              >
                {createCred.isPending ? 'Creating…' : isMcp ? 'Create connection' : 'Create key'}
              </button>
            </>
          )}
        >
          {created ? (
            <div className="space-y-3">
              <p className="text-sm text-fg-muted">
                Copy the {isMcp ? 'token' : 'API key'} now. It won&apos;t be shown again.
              </p>
              <OneTimeTokenBlock token={created.token} />
              {isMcp ? (
                <div className="space-y-1.5">
                  <p className="text-xs font-medium text-fg-muted">Endpoint</p>
                  <OneTimeTokenBlock token={mcpUrl} label="Copy endpoint" tone="default" />
                </div>
              ) : null}
            </div>
          ) : (
            <form
              id={nameId + '-form'}
              className="space-y-4"
              onSubmit={(event) => { event.preventDefault(); void handleCreate() }}
            >
              <div>
                <label htmlFor={nameId} className="mb-1.5 block text-sm text-fg-muted">Name</label>
                <input
                  id={nameId}
                  type="text"
                  value={name}
                  onChange={(event) => setName(event.target.value)}
                  placeholder={isMcp ? 'e.g. Cursor' : 'e.g. Nightly build'}
                  className={FIELD_CLASS}
                  autoFocus
                />
              </div>
              <div className="grid gap-3 sm:grid-cols-2">
                <div>
                  <label htmlFor={roleSelectId} className="mb-1.5 block text-sm text-fg-muted">Lab role</label>
                  <DialogSelect id={roleSelectId} value={roleValue} options={roleOptions} onChange={setRoleValue} />
                </div>
                <div>
                  <label htmlFor={expirySelectId} className="mb-1.5 block text-sm text-fg-muted">Expiration</label>
                  <DialogSelect id={expirySelectId} value={expiry} options={EXPIRY_OPTIONS} onChange={setExpiry} />
                </div>
              </div>
              {isMcp ? (
                <details className="text-xs text-fg-muted">
                  <summary className="cursor-pointer">Allowed tools ({previewMcpTools.length})</summary>
                  <ul className="mt-2 space-y-1 font-mono">{previewMcpTools.map((tool) => <li key={tool}>{tool}</li>)}</ul>
                </details>
              ) : null}
              {error ? <p role="alert" className="text-xs text-error">{error}</p> : null}
            </form>
          )}
        </StandardDialog>
      ) : null}

      {isLoading ? (
        <CenteredLoader className="min-h-24" />
      ) : isError ? (
        <CollectionState kind="error" title={isMcp ? 'Could not load connections.' : 'Could not load API keys.'} onRetry={refetch} />
      ) : credentials.length === 0 ? (
        <CollectionState kind="empty" icon={Icon} title={isMcp ? 'No active MCP connections' : 'No active API keys'} />
      ) : (
        <div className="space-y-2">
          {credentials.map((cred) => (
            <PanelItemRow
              key={cred.id}
              icon={<Icon className="h-4 w-4 text-fg-muted" />}
              title={cred.name}
              metadata={[
                `${cred.token_prefix}…`,
                cred.lab_role_name,
                cred.expires_at ? `Expires ${new Date(cred.expires_at).toLocaleDateString()}` : 'No expiration',
                cred.last_used_at ? `Last used ${new Date(cred.last_used_at).toLocaleDateString()}` : 'Never used',
              ].filter(Boolean).join(' · ')}
              actions={canManage && (
                <button type="button" className="btn-ghost btn-icon btn-sm text-error hover:bg-error/10"
                  aria-label={`Revoke ${cred.name}`} title={`Revoke ${cred.name}`}
                  onClick={() => revokeCred.mutate(cred.id)} disabled={revokeCred.isPending}>
                  <Trash2 className="h-4 w-4" />
                </button>
              )}
            />
          ))}
        </div>
      )}
      {revokeCred.isError ? <p role="alert" className="text-xs text-error">{revokeCred.error.message}</p> : null}
    </div>
  )
}

function GeneralSection({ lab, canUpdate }: { lab: Lab; canUpdate: boolean }) {
  const nameId = useId()
  const descriptionId = useId()
  const queryClient = useQueryClient()
  const updateLab = useMutation({
    mutationFn: (data: { name: string; description: string | null }) =>
      api.patch<Lab>(`/v1/labs/${lab.id}`, data),
    onSuccess: () => {
      queryClient.invalidateQueries({ queryKey: ['labs'] })
    },
  })
  const [name, setName] = useState(lab.name)
  const [description, setDescription] = useState(lab.description ?? '')
  const [saved, setSaved] = useState(false)
  const [error, setError] = useState<string | null>(null)
  const isDirty = name.trim() !== lab.name || description.trim() !== (lab.description ?? '')

  const handleSave = async () => {
    setError(null)
    setSaved(false)
    try {
      await updateLab.mutateAsync({
        name: name.trim(),
        description: description.trim() || null,
      })
      setSaved(true)
    } catch (err) {
      setError((err as Error).message || 'Failed to update lab')
    }
  }

  return (
    <div className="space-y-4">
      <PanelSectionHeader
        title="General"
        description="Name and describe this lab for teammates."
        icon={<Settings className="h-5 w-5" />}
        action={canUpdate ? (
          <div className="flex items-center gap-2">
            {saved ? <span className="text-xs text-green-400">Saved</span> : null}
            <button
              type="button"
              onClick={handleSave}
              disabled={!name.trim() || updateLab.isPending || !isDirty}
              className="btn-primary btn-sm"
            >
              {updateLab.isPending ? 'Saving…' : 'Save changes'}
            </button>
          </div>
        ) : undefined}
      />

      {error ? <p role="alert" className="text-xs text-error">{error}</p> : null}

      <div className="rounded-lg border border-line p-5 space-y-4">
        <div>
          <label htmlFor={nameId} className="mb-1.5 block text-sm text-fg-muted">Lab name</label>
          <input
            type="text"
            id={nameId}
            disabled={!canUpdate}
            value={name}
            onChange={(event) => { setName(event.target.value); setSaved(false) }}
            className={FIELD_CLASS}
          />
        </div>
        <div>
          <label htmlFor={descriptionId} className="mb-1.5 block text-sm text-fg-muted">Description</label>
          <textarea
            id={descriptionId}
            rows={3}
            disabled={!canUpdate}
            placeholder="Describe what this lab is used for..."
            value={description}
            onChange={(event) => { setDescription(event.target.value); setSaved(false) }}
            className={`${FIELD_CLASS} resize-y`}
          />
        </div>
      </div>
    </div>
  )
}

function DeleteLabSection({ lab }: { lab: Lab }) {
  const navigate = useNavigate()
  const queryClient = useQueryClient()
  const [deleteOpen, setDeleteOpen] = useState(false)
  const [error, setError] = useState<string | null>(null)
  const deleteLab = useMutation({
    mutationFn: () => api.delete<void>(`/v1/labs/${lab.id}`),
    onSuccess: () => {
      queryClient.invalidateQueries({ queryKey: ['labs'] })
    },
  })

  const handleDelete = async () => {
    setError(null)
    try {
      await deleteLab.mutateAsync()
      setDeleteOpen(false)
      navigate('/labs')
    } catch (err) {
      setDeleteOpen(false)
      setError((err as Error).message || 'Failed to delete lab (requires Lab Admin)')
    }
  }

  return (
    <div className="space-y-2">
      {error && <p role="alert" className="text-xs text-error">{error}</p>}
      <div className="flex flex-col gap-3 rounded-lg border border-error/30 p-4 sm:flex-row sm:items-center sm:justify-between">
        <div>
          <div className="text-sm font-medium text-error">Delete this lab</div>
          <p className="mt-0.5 text-xs text-fg-subtle">
            Permanently removes runs, workflows, roles, and credentials. Requires Lab Admin.
          </p>
        </div>
        <button
          type="button"
          onClick={() => setDeleteOpen(true)}
          disabled={deleteLab.isPending}
          className="btn-danger btn-sm shrink-0"
        >
          Delete Lab
        </button>
      </div>

      <StandardDialog
        open={deleteOpen}
        role="alertdialog"
        tone="danger"
        size="md"
        icon={<Trash2 className="h-4 w-4" />}
        title="Delete lab"
        description="This action cannot be undone."
        onClose={() => {
          if (!deleteLab.isPending) setDeleteOpen(false)
        }}
        footer={
          <>
            <button
              type="button"
              className="btn-secondary btn-sm"
              onClick={() => setDeleteOpen(false)}
              disabled={deleteLab.isPending}
            >
              Cancel
            </button>
            <button
              type="button"
              className="btn-danger btn-sm"
              onClick={handleDelete}
              disabled={deleteLab.isPending}
            >
              {deleteLab.isPending ? 'Deleting...' : 'Delete Lab'}
            </button>
          </>
        }
      >
        <p className="text-sm text-fg-muted">
          Permanently delete <span className="font-medium text-fg">{lab.name}</span> and all its runs, roles, and credentials?
        </p>
      </StandardDialog>
    </div>
  )
}
