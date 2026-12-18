import { useQuery } from '@tanstack/react-query'

import type { LabModelRoutesResponse } from '@/types'
import { api } from '../client'
import { labModelRouteKeys } from '../queryKeys'

export function useLabModelRoutes(
  labId: string,
  options?: { includeUnavailable?: boolean; enabled?: boolean },
) {
  const includeUnavailable = options?.includeUnavailable ?? false
  return useQuery({
    queryKey: labModelRouteKeys.list(labId, includeUnavailable),
    queryFn: () => api.get<LabModelRoutesResponse>(
      `/v1/labs/${labId}/model-routes`,
      includeUnavailable ? { include_unavailable: true } : undefined,
    ),
    staleTime: 5_000,
    enabled: Boolean(labId) && (options?.enabled ?? true),
  })
}
