import { useQuery } from '@tanstack/react-query'

import { api } from '../client'
import { useActiveTeamId } from './auth'
import type { Lab } from '@/types'

export function useLabs() {
  const teamId = useActiveTeamId()
  return useQuery({
    queryKey: ['teams', teamId, 'labs'],
    queryFn: () => api.get<{ labs: Lab[]; total: number }>(`/v1/teams/${teamId}/labs`),
    enabled: !!teamId,
  })
}

export function useLab(labId: string) {
  return useQuery({
    queryKey: ['labs', labId],
    queryFn: () => api.get<Lab>(`/v1/labs/${labId}`),
    enabled: !!labId,
  })
}
