import type { QueryClient, QueryFilters } from '@tanstack/react-query'

export function invalidateActiveTeamQueries(queryClient: QueryClient) {
  queryClient.invalidateQueries({ queryKey: ['currentUser'] })
  queryClient.invalidateQueries({ queryKey: ['teams'] })
}

export const teamLabsQueryFilter = {
  predicate: (query) => {
    const key = query.queryKey
    return key.length === 3 && key[0] === 'teams' && key[2] === 'labs'
  },
} satisfies QueryFilters

export function invalidateTeamLabsQueries(queryClient: QueryClient) {
  return queryClient.invalidateQueries(teamLabsQueryFilter)
}
