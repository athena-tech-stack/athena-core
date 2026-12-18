import { useMemo, useState } from 'react'
import { Mail, Trash2, User, Users } from 'lucide-react'

import { formatApiErrorMessage } from '@/api/client'
import {
  useSelectTeam,
  useCreateInvite,
  useCurrentUser,
  useMyTeams,
  useRemoveTeamMember,
  useRevokeInvite,
  useTeamInvites,
  useTeamMembers,
} from '@/api/hooks'
import { useTeamRoles, useUpdateTeamMemberRole } from '@/api/hooks/rbac'
import { TeamRolesSection } from '@/components/settings/TeamRolesSection'
import CenteredLoader from '@/components/ui/CenteredLoader'
import CollectionState from '@/components/ui/CollectionState'
import DialogSelect from '@/components/ui/DialogSelect'
import { PanelItemRow } from '@/components/ui/PanelItemRow'
import { buildTeamRoleOptions, decodeTeamRoleRef } from '@/utils/roleRef'
import ProductTeamBillingPanel from '@product/surfaces/teamBilling'
import { getSeatLimitInviteMessage } from '@product/surfaces/teamLimitMessages'

export default function TeamPage() {
  const teamsQuery = useMyTeams()
  const teams = teamsQuery.data
  const { data: user } = useCurrentUser()
  const selectTeam = useSelectTeam()
  const createInvite = useCreateInvite()
  const revokeInvite = useRevokeInvite()
  const removeMember = useRemoveTeamMember()

  const [inviteEmail, setInviteEmail] = useState('')
  const [inviteError, setInviteError] = useState<string | null>(null)
  const [inviteSuccess, setInviteSuccess] = useState<string | null>(null)

  const activeTeamId = user?.selected_team_id ?? ''
  const activeTeam = useMemo(
    () => teams?.find((team) => team.id === activeTeamId) ?? null,
    [activeTeamId, teams],
  )

  const canListInvites = activeTeam?.capabilities.can_list_invites ?? false
  const canManageRoles = activeTeam?.capabilities.can_manage_roles === true
  const membersQuery = useTeamMembers(activeTeam?.id ?? '')
  const invitesQuery = useTeamInvites(activeTeam?.id ?? '', canListInvites)
  const teamRolesQuery = useTeamRoles(activeTeam?.id ?? '', Boolean(activeTeam?.id))
  const updateMemberRole = useUpdateTeamMemberRole(activeTeam?.id ?? '')
  const members = membersQuery.data
  const invites = canListInvites ? invitesQuery.data : []

  const memberRoleOptions = useMemo(
    () => buildTeamRoleOptions(teamRolesQuery.data?.custom_roles ?? []),
    [teamRolesQuery.data?.custom_roles],
  )

  if (teamsQuery.data === undefined && teamsQuery.isLoading) {
    return <CenteredLoader className="min-h-48" />
  }

  if (teamsQuery.data === undefined && teamsQuery.isError) {
    return (
      <CollectionState
        kind="error"
        title="Unable to load teams."
        onRetry={() => teamsQuery.refetch()}
      />
    )
  }

  if (!activeTeam) {
    return (
      <CollectionState
        kind="empty"
        icon={Users}
        title="No teams available."
      />
    )
  }

  const collaborationLoading = (
    (members === undefined && membersQuery.isLoading)
    || (canListInvites && invites === undefined && invitesQuery.isLoading)
  )
  if (collaborationLoading) {
    return <CenteredLoader className="min-h-48" />
  }

  if (members === undefined || (canListInvites && invites === undefined)) {
    return (
      <CollectionState
        kind="error"
        title="Unable to load team details."
        onRetry={() => Promise.all([
          membersQuery.refetch(),
          ...(canListInvites ? [invitesQuery.refetch()] : []),
        ])}
      />
    )
  }

  const pendingInvites = (invites ?? []).filter((invite) => invite.status === 'pending')
  const occupiedSeats = activeTeam.occupied_seats
  const maxSeats = activeTeam.max_seats
  const hasUnlimitedSeats = maxSeats == null
  const canManageMembers = activeTeam.capabilities.can_manage_members
  const canManageInvites = activeTeam.capabilities.can_manage_invites
  const canInvite = canManageInvites && (hasUnlimitedSeats || occupiedSeats < maxSeats)

  const handleInvite = () => {
    if (!inviteEmail.trim() || !canInvite || createInvite.isPending) return
    setInviteError(null)
    setInviteSuccess(null)
    createInvite.mutate(
      { teamId: activeTeam.id, data: { email: inviteEmail.trim(), role: 'member' } },
      {
        onSuccess: () => {
          setInviteSuccess(`Invite sent to ${inviteEmail.trim()}`)
          setInviteEmail('')
        },
        onError: (error) => {
          setInviteError((error as Error).message || 'Failed to send invite')
        },
      },
    )
  }

  return (
    <div className="space-y-6">
      <div className="rounded-lg border border-line p-4">
        <div className="mb-4 flex flex-col gap-2 sm:flex-row sm:items-start sm:justify-between">
          <div>
            <div className="flex items-center gap-2">
              <Users className="w-4 h-4 text-fg-muted" />
              <h3 className="font-medium text-fg-muted text-lg">Teams</h3>
            </div>
            <p className="mt-1 text-xs text-fg-subtle">
              {teams && teams.length > 1
                ? 'Switch the active team for members and invites.'
                : 'Your current team for collaboration, members, and invites.'}
            </p>
          </div>
        </div>

        <div className="space-y-3">
          {teams?.map((team) => {
            const isActive = team.id === activeTeam.id
            return (
              <button
                key={team.id}
                type="button"
                aria-pressed={isActive}
                disabled={selectTeam.isPending}
                onClick={() => {
                  if (!isActive && !selectTeam.isPending) {
                    setInviteError(null)
                    setInviteSuccess(null)
                    selectTeam.mutate(team.id, {
                      onError: (error) => {
                        setInviteError(formatApiErrorMessage(error, 'Failed to switch team'))
                      },
                    })
                  }
                }}
                className={`w-full rounded-lg border px-4 py-3 text-left transition-colors focus:outline-none focus-visible:ring-2 focus-visible:ring-athena-500/40 ${
                  isActive
                    ? 'cursor-default border-athena-500/30 bg-athena-500/5'
                    : 'border-line bg-bg hover:border-fg-subtle hover:bg-bg-secondary/40'
                }`}
              >
                <div className="min-w-0">
                  <div className="flex flex-wrap items-center gap-2">
                    <div className="text-sm font-medium text-fg">{team.name}</div>
                  </div>
                  <div className="mt-1.5 text-xs text-fg-subtle">
                    {team.occupied_seats} / {team.max_seats == null ? 'Unlimited' : team.max_seats} seats used
                    <span className="mx-2">·</span>
                    {team.role_name}
                  </div>
                </div>
              </button>
            )
          })}
        </div>
      </div>

      <div className="rounded-lg border border-line p-4 space-y-4">
        <h3 className="font-medium text-fg-muted text-lg">Members</h3>
        <div className="space-y-2">
          {members?.map((member) => {
            const isSelf = member.user_id === user?.id
            const canEditRow = canManageMembers && !isSelf
            const roleValue = member.custom_role_id
              ? `custom:${member.custom_role_id}`
              : `built_in:${member.role}`
            const displayName = member.user_display_name || member.user_email?.split('@')[0] || 'Unknown'
            return (
              <PanelItemRow
                key={member.id}
                icon={<User className="h-4 w-4 text-fg-muted" />}
                title={isSelf ? `${displayName} (you)` : displayName}
                metadata={member.user_email ?? undefined}
                actions={(
                  <div className="flex items-center gap-2">
                    <div className="w-44" title={isSelf ? 'You cannot change your own team role' : undefined}>
                      <DialogSelect
                        id={`team-member-role-${member.user_id}`}
                        value={roleValue}
                        options={memberRoleOptions}
                        disabled={!canEditRow || updateMemberRole.isPending}
                        onChange={(value) =>
                          updateMemberRole.mutate({
                            userId: member.user_id,
                            role: decodeTeamRoleRef(value),
                          })
                        }
                      />
                    </div>
                    {canManageMembers ? (
                      canEditRow ? (
                        <button
                          type="button"
                          onClick={() => {
                            setInviteError(null)
                            removeMember.mutate(
                              { teamId: activeTeam.id, userId: member.user_id },
                              {
                                onError: (error) => {
                                  setInviteError(formatApiErrorMessage(error, 'Failed to remove member'))
                                },
                              },
                            )
                          }}
                          disabled={removeMember.isPending}
                          aria-label={`Remove ${displayName}`}
                          title="Remove member"
                          className="btn-ghost btn-icon btn-sm text-error hover:bg-error/10 disabled:opacity-50"
                        >
                          <Trash2 className="h-4 w-4" />
                        </button>
                      ) : (
                        <span className="h-8 w-8 shrink-0" aria-hidden="true" />
                      )
                    ) : null}
                  </div>
                )}
              />
            )
          })}
        </div>
      </div>

      {canManageInvites ? (
        <div className="rounded-lg border border-line p-4">
          <div>
            <h3 className="font-medium text-fg-muted text-lg">Invite Member</h3>
            <p className="mt-1 text-xs text-fg-subtle">
              Invite teammates to collaborate in <span className="text-fg">{activeTeam.name}</span>.
            </p>
            <div className="mt-4 flex flex-col gap-3 sm:flex-row sm:items-center">
              <div className="relative flex-1">
                <Mail className="absolute left-3 top-1/2 h-4 w-4 -translate-y-1/2 text-fg-subtle" />
                <input
                  type="email"
                  value={inviteEmail}
                  onChange={(event) => {
                    setInviteEmail(event.target.value)
                    setInviteError(null)
                    setInviteSuccess(null)
                  }}
                  onKeyDown={(event) => event.key === 'Enter' && handleInvite()}
                  placeholder="colleague@company.com"
                  className="input input-sm pl-9"
                />
              </div>
              <button
                onClick={handleInvite}
                disabled={createInvite.isPending || !inviteEmail.trim() || !canInvite}
                className="btn-primary btn-sm w-full shrink-0 whitespace-nowrap sm:w-auto"
              >
                {createInvite.isPending ? 'Sending...' : 'Send Invite'}
              </button>
            </div>
            {inviteError ? <p className="mt-2 text-xs text-red-400">{inviteError}</p> : null}
            {inviteSuccess ? <p className="mt-2 text-xs text-green-400">{inviteSuccess}</p> : null}
            {!hasUnlimitedSeats && occupiedSeats >= maxSeats ? (
              <p className="mt-2 text-xs text-fg-subtle">
                {getSeatLimitInviteMessage(maxSeats)}
              </p>
            ) : null}
          </div>
        </div>
      ) : null}

      <TeamRolesSection teamId={activeTeam.id} canManage={canManageRoles} />

      <ProductTeamBillingPanel occupiedSeats={occupiedSeats} />

      {pendingInvites.length > 0 ? (
        <div className="rounded-lg border border-line p-4">
          <div className="mb-4">
            <h3 className="font-medium text-fg-muted text-lg">Pending invites</h3>
          </div>
          <div className="divide-y divide-line">
            {pendingInvites.map((invite) => (
              <div
                key={invite.id}
                className="flex flex-col gap-3 py-3 first:pt-0 last:pb-0 sm:flex-row sm:items-center sm:justify-between"
              >
                <div className="min-w-0">
                  <div className="flex min-w-0 flex-wrap items-baseline gap-x-2 gap-y-1">
                    <div className="truncate text-sm font-medium text-fg">{invite.email}</div>
                    <span className="shrink-0 text-xs text-fg-subtle">
                      Expires {new Date(invite.expires_at).toLocaleDateString()}
                    </span>
                  </div>
                </div>
                {canManageInvites ? (
                  <button
                    onClick={() => revokeInvite.mutate({ teamId: activeTeam.id, inviteId: invite.id })}
                    disabled={revokeInvite.isPending}
                    className="inline-flex items-center justify-center rounded-md border border-line px-2.5 py-1 text-xs text-fg-muted transition-colors hover:border-red-500/30 hover:text-red-400 disabled:opacity-50"
                  >
                    Revoke
                  </button>
                ) : null}
              </div>
            ))}
          </div>
        </div>
      ) : null}
    </div>
  )
}
