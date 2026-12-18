import { useQuery } from '@tanstack/react-query'
import { repoBranchesQueryOptions } from '../repoBranches'

export function useRepoBranches(labId: string, canonicalRef: string, enabled = false) {
  return useQuery({
    ...repoBranchesQueryOptions(labId, canonicalRef),
    enabled: enabled && !!labId && !!canonicalRef,
  })
}
