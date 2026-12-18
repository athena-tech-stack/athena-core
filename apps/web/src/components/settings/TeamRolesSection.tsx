import { Plus, Shield } from 'lucide-react'
import {
  useCreateTeamRole,
  useDeleteTeamRole,
  useTeamRoles,
  useUpdateTeamRole,
} from '@/api/hooks/rbac'
import { RolesCatalogSection } from '@/components/settings/RolesCatalogSection'
import CenteredLoader from '@/components/ui/CenteredLoader'
import CollectionState from '@/components/ui/CollectionState'

export function TeamRolesSection({
  teamId,
  canManage,
}: {
  teamId: string
  canManage: boolean
}) {
  const rolesQuery = useTeamRoles(teamId)
  const createRole = useCreateTeamRole(teamId)
  const updateRole = useUpdateTeamRole(teamId)
  const deleteRole = useDeleteTeamRole(teamId)
  const busy = createRole.isPending || updateRole.isPending || deleteRole.isPending

  return (
    <div className="rounded-lg border border-line p-4 space-y-4">
      {rolesQuery.isPending ? (
        <>
          <div className="flex items-center gap-2">
            <Shield className="h-4 w-4 text-fg-muted" />
            <h3 className="font-medium text-fg-muted text-lg">Team Roles</h3>
          </div>
          <CenteredLoader className="min-h-20" />
        </>
      ) : rolesQuery.isError ? (
        <CollectionState
          kind="error"
          title="Could not load team roles."
          onRetry={() => rolesQuery.refetch()}
        />
      ) : (
        <RolesCatalogSection
          scopeLabel="team"
          defaultBuiltInRoleKey="member"
          namePlaceholder="e.g. Lab provisioner"
          canManage={canManage}
          builtInRoles={rolesQuery.data.built_in_roles}
          customRoles={rolesQuery.data.custom_roles}
          actionCatalog={rolesQuery.data.action_catalog}
          busy={busy}
          onCreateRole={(body) => createRole.mutateAsync(body)}
          onUpdateRole={(roleId, body) => updateRole.mutateAsync({ roleId, ...body })}
          onDeleteRole={(roleId) => deleteRole.mutateAsync(roleId)}
          header={(openCreate) => (
            <div className="flex items-center justify-between gap-3">
              <div>
                <div className="flex items-center gap-2">
                  <Shield className="h-4 w-4 text-fg-muted" />
                  <h3 className="font-medium text-fg-muted text-lg">Team Roles</h3>
                </div>
                <p className="mt-1 text-xs text-fg-subtle">
                  Built-in and custom team-level roles for members and Team API keys.
                </p>
              </div>
              {canManage ? (
                <button type="button" className="btn-primary btn-sm shrink-0" onClick={openCreate}>
                  <Plus className="h-3.5 w-3.5" />
                  Create role
                </button>
              ) : null}
            </div>
          )}
        />
      )}
    </div>
  )
}
