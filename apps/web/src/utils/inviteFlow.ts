import type { QueryClient } from '@tanstack/react-query'

import { invalidateActiveTeamQueries } from '@/api/cacheInvalidation'
import { api } from '@/api/client'
import type { InviteStatus } from '@/types'

export function buildInviteAuthUrl(path: '/login' | '/register', inviteToken: string): string {
  return `${path}?invite=${encodeURIComponent(inviteToken)}`
}

export async function getPostAuthInviteDestination(
  inviteToken: string,
  queryClient: QueryClient,
): Promise<string> {
  try {
    const status = await api.get<InviteStatus>(`/teams/invites/${inviteToken}/status`)
    if (status.state === 'ready' || status.state === 'already_member') {
      await api.post('/teams/invites/accept', { token: inviteToken })
      invalidateActiveTeamQueries(queryClient)
      return '/app/settings?tab=team&joined=true'
    }
  } catch {
    // Fall back to the invite page to show the server-resolved state.
  }

  return `/invite/${encodeURIComponent(inviteToken)}`
}
