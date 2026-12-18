import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query'

import { api } from '../client'
import type {
  Credential,
  CredentialListResponse,
  CreateProviderCredentialRequest,
  CreateSecretRequest,
} from '@/types'

export function useCredentials(labId: string) {
  return useQuery({
    queryKey: ['labs', labId, 'credentials'],
    queryFn: () => api.get<CredentialListResponse>(`/v1/labs/${labId}/credentials`),
    enabled: !!labId,
  })
}

export function useCreateSecret() {
  const queryClient = useQueryClient()
  return useMutation({
    mutationFn: ({ labId, data }: { labId: string; data: CreateSecretRequest }) =>
      api.post<Credential>(`/v1/labs/${labId}/credentials/secrets`, data),
    onSuccess: (_, variables) => {
      queryClient.invalidateQueries({ queryKey: ['labs', variables.labId, 'credentials'] })
    },
  })
}

export function useCreateProviderCredential() {
  const queryClient = useQueryClient()
  return useMutation({
    mutationFn: ({ labId, data }: { labId: string; data: CreateProviderCredentialRequest }) =>
      api.post<Credential>(`/v1/labs/${labId}/credentials/providers`, data),
    onSuccess: (_, variables) => {
      queryClient.invalidateQueries({ queryKey: ['labs', variables.labId, 'credentials'] })
    },
  })
}

export function useDeleteCredential() {
  const queryClient = useQueryClient()
  return useMutation({
    mutationFn: ({ labId, credentialId }: { labId: string; credentialId: string }) =>
      api.delete(`/v1/labs/${labId}/credentials/${credentialId}`),
    onSuccess: (_, variables) => {
      queryClient.invalidateQueries({ queryKey: ['labs', variables.labId, 'credentials'] })
    },
  })
}
