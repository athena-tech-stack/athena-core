import { useQuery } from '@tanstack/react-query'

import { api } from '../client'
import { workspaceKeys } from '../queryKeys'
import type { Workspace } from '@/types'

export function useWorkspaces(labId: string) {
  return useQuery({
    queryKey: workspaceKeys.list(labId),
    queryFn: ({ signal }) =>
      api.get<{ workspaces: Workspace[]; total: number }>('/v1/workspaces', {
        lab_id: labId,
      }, { signal }),
    enabled: !!labId,
    // Keep a mount/focus refetch safety net in case realtime updates were missed.
    refetchInterval: false,
    staleTime: 0,
    refetchOnMount: 'always',
    refetchOnWindowFocus: true,
  })
}
