import { useMutation, useQuery, useQueryClient, type QueryClient } from '@tanstack/react-query'

import type {
  CreateInferenceConnectionRequest,
  CreateTeamModelRequest,
  InferenceConnection,
  InferenceConnectionsResponse,
  TeamModelsResponse,
  TeamModel,
  UpdateTeamModelRequest,
  UpdateInferenceConnectionRoutesRequest,
} from '@/types'
import { api } from '../client'
import { teamAccessKeys } from '../queryKeys'
import { useActiveTeamId } from './auth'

function invalidateModelRoutingQueries(
  queryClient: QueryClient,
  teamId: string,
) {
  void queryClient.invalidateQueries({
    queryKey: teamAccessKeys.modelCatalogRoot(teamId),
  })
  void queryClient.invalidateQueries({
    queryKey: teamAccessKeys.inferenceConnections(teamId),
  })
  void queryClient.invalidateQueries({
    predicate: (query) => {
      const key = query.queryKey as readonly unknown[]
      return key.length >= 3 && key[0] === 'labs' && key[2] === 'model-routes'
    },
  })
}

export function useTeamModels(options?: {
  includeUnavailable?: boolean
  enabled?: boolean
}) {
  const teamId = useActiveTeamId()
  const includeUnavailable = options?.includeUnavailable ?? false

  return useQuery({
    queryKey: teamAccessKeys.modelCatalog(teamId, includeUnavailable),
    queryFn: () => api.get<TeamModelsResponse>(
      `/v1/teams/${teamId}/models`,
      includeUnavailable ? { include_unavailable: true } : undefined,
    ),
    staleTime: 5_000,
    enabled: Boolean(teamId) && (options?.enabled ?? true),
  })
}

export function useInferenceConnections(options?: { enabled?: boolean }) {
  const teamId = useActiveTeamId()

  return useQuery({
    queryKey: teamAccessKeys.inferenceConnections(teamId),
    queryFn: () => api.get<InferenceConnectionsResponse>(
      `/v1/teams/${teamId}/inference-connections`,
    ),
    staleTime: 5_000,
    enabled: Boolean(teamId) && (options?.enabled ?? true),
  })
}

export function useCreateTeamModel() {
  const teamId = useActiveTeamId()
  const queryClient = useQueryClient()
  return useMutation({
    mutationFn: (request: CreateTeamModelRequest) => api.post<TeamModel>(
      `/v1/teams/${teamId}/models`, request,
    ),
    onSuccess: () => invalidateModelRoutingQueries(queryClient, teamId),
  })
}

export function useUpdateTeamModel() {
  const teamId = useActiveTeamId()
  const queryClient = useQueryClient()
  return useMutation({
    mutationFn: ({ modelId, request }: { modelId: string; request: UpdateTeamModelRequest }) => (
      api.patch<TeamModel>(`/v1/teams/${teamId}/models/${modelId}`, request)
    ),
    onSuccess: () => invalidateModelRoutingQueries(queryClient, teamId),
  })
}

export function useDeleteTeamModel() {
  const teamId = useActiveTeamId()
  const queryClient = useQueryClient()
  return useMutation({
    mutationFn: (modelId: string) => api.delete<void>(`/v1/teams/${teamId}/models/${modelId}`),
    onSuccess: () => invalidateModelRoutingQueries(queryClient, teamId),
  })
}

export function useCreateInferenceConnection() {
  const teamId = useActiveTeamId()
  const queryClient = useQueryClient()

  return useMutation({
    mutationFn: (request: CreateInferenceConnectionRequest) => (
      api.post<InferenceConnection>(
        `/v1/teams/${teamId}/inference-connections`,
        request,
      )
    ),
    onSuccess: () => invalidateModelRoutingQueries(queryClient, teamId),
  })
}

export function useUpdateInferenceConnectionRoutes() {
  const teamId = useActiveTeamId()
  const queryClient = useQueryClient()

  return useMutation({
    mutationFn: ({
      connectionId,
      request,
    }: {
      connectionId: string
      request: UpdateInferenceConnectionRoutesRequest
    }) => api.put<InferenceConnection>(
      `/v1/teams/${teamId}/inference-connections/${connectionId}/routes`,
      request,
    ),
    onSuccess: () => invalidateModelRoutingQueries(queryClient, teamId),
  })
}

export function useDeleteInferenceConnection() {
  const teamId = useActiveTeamId()
  const queryClient = useQueryClient()

  return useMutation({
    mutationFn: (connectionId: string) => api.delete<void>(
      `/v1/teams/${teamId}/inference-connections/${connectionId}`,
    ),
    onSuccess: () => invalidateModelRoutingQueries(queryClient, teamId),
  })
}
