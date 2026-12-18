import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query'
import { protoTimestampIso } from '../protoTimestamp'

import { api } from '../client'
import { grpcWebUnary } from '../grpcWeb'
import { computeKeys } from '../queryKeys'
import type {
  RunProfile as ProtoRunProfile,
  RunProfileSummary as ProtoRunProfileSummary,
} from '@/api/generated/proto/athena/run/v1/profile_pb'
import { RunProfileService } from '@/api/generated/proto/athena/run/v1/run_service_pb'
import type {
  ComputeIdentity,
  ComputeIdentityListResponse,
  ComputePoolScope,
  ComputeRunnerBackendKind,
  ComputeSummary,
  ComputePoolRecord,
  ComputePoolRetirementReadiness,
  RunProfile,
  RunProfileSummary,
} from '@/types'

// Keep the cutover route family centralized while the server and browser
// deploy atomically; components never depend on path spelling.
const computePoolsPath = (labId: string) => `/labs/${labId}/compute-pools`
const computeIdentitiesPath = (labId: string) => `/labs/${labId}/compute-identities`
const activeComputeIdentitiesPath = (labId: string) =>
  `${computeIdentitiesPath(labId)}?active_only=true`

function requiredTimestampIso(
  timestamp: ProtoRunProfile['createdAt'],
  field: string,
): string {
  if (!timestamp) throw new Error(`Canonical Run Profile response omitted ${field}`)
  return protoTimestampIso(timestamp)
}

function runProfileSummary(profile: ProtoRunProfileSummary): RunProfileSummary {
  return {
    id: profile.profileId,
    name: profile.name,
    created_at: requiredTimestampIso(profile.createdAt, 'created_at'),
  }
}

function runProfile(profile: ProtoRunProfile): RunProfile {
  if (!profile.spec) {
    throw new Error('Canonical Run Profile response omitted spec')
  }
  return {
    id: profile.profileId,
    name: profile.name,
    created_at: requiredTimestampIso(profile.createdAt, 'created_at'),
    lab_id: profile.labId,
    spec: profile.spec,
    read_only_yaml: profile.readOnlyYaml,
  }
}

export function useComputeSummary(
  labId: string,
  options?: { enabled?: boolean }
) {
  return useQuery({
    queryKey: computeKeys.summary(labId),
    queryFn: () => api.get<ComputeSummary>(`/v1/labs/${labId}/compute-summary`),
    enabled: !!labId && (options?.enabled ?? true),
    refetchInterval: 10_000,
    refetchIntervalInBackground: false,
    staleTime: 5_000,
  })
}

export function useComputePoolRetirementReadiness(
  labId: string,
  poolId: string | null,
  options?: { enabled?: boolean },
) {
  return useQuery({
    queryKey: computeKeys.retirementReadiness(labId, poolId),
    queryFn: () => api.get<ComputePoolRetirementReadiness>(
      `${computePoolsPath(labId)}/${poolId}/retirement-readiness`,
    ),
    enabled: !!labId && !!poolId && (options?.enabled ?? true),
    staleTime: 0,
  })
}

export function useComputeIdentities(labId: string) {
  return useQuery({
    queryKey: computeKeys.identities(labId),
    queryFn: () => api.get<ComputeIdentityListResponse>(activeComputeIdentitiesPath(labId)),
    enabled: !!labId,
  })
}

export function useRunProfiles(labId: string) {
  return useQuery({
    queryKey: computeKeys.runProfiles(labId),
    queryFn: async () => {
      const response = await grpcWebUnary(
        RunProfileService.method.listRunProfiles,
        { labId },
      )
      return { profiles: response.profiles.map(runProfileSummary) }
    },
    enabled: !!labId,
  })
}

export function useRunProfile(labId: string, profileId: string | null) {
  return useQuery({
    queryKey: computeKeys.runProfile(labId, profileId),
    queryFn: async () => runProfile(await grpcWebUnary(
      RunProfileService.method.getRunProfile,
      { profileId: profileId ?? '' },
    )),
    enabled: !!labId && !!profileId,
  })
}

export function useDeleteRunProfile(labId: string) {
  const queryClient = useQueryClient()
  return useMutation({
    mutationFn: async (profileId: string) => {
      await grpcWebUnary(
        RunProfileService.method.deleteRunProfile,
        { profileId },
      )
    },
    onSuccess: () => queryClient.invalidateQueries({ queryKey: computeKeys.runProfiles(labId) }),
  })
}

export function useCreateRunProfileFromRun(labId: string) {
  const queryClient = useQueryClient()
  return useMutation({
    mutationFn: async (input: { run_id: string; name: string }) => runProfile(
      await grpcWebUnary(
        RunProfileService.method.createRunProfileFromRun,
        {
          labId,
          runId: input.run_id,
          name: input.name,
        },
      ),
    ),
    onSuccess: () => queryClient.invalidateQueries({ queryKey: computeKeys.runProfiles(labId) }),
  })
}

export interface CreateComputeIdentityInput {
  name?: string
  compute_pool_id: string
  daemon_enabled: boolean
  allowed_backends: ComputeRunnerBackendKind[]
}

export interface CreateComputePoolInput {
  name: string
  scope: ComputePoolScope
  metadata?: Record<string, unknown>
}

export function useCreateComputePool(labId: string) {
  const queryClient = useQueryClient()
  return useMutation({
    mutationFn: (input: CreateComputePoolInput) =>
      api.post<ComputePoolRecord>(computePoolsPath(labId), {
        name: input.name,
        scope: input.scope,
        metadata: input.metadata ?? {},
      }),
    onSuccess: () => {
      queryClient.invalidateQueries({ queryKey: computeKeys.pools(labId) })
      queryClient.invalidateQueries({ queryKey: computeKeys.summary(labId) })
    },
  })
}

/** Retire an empty pool from the live namespace. Attached capacity is removed separately. */
export function useDeleteComputePool(labId: string) {
  const queryClient = useQueryClient()
  return useMutation({
    mutationFn: (poolId: string) =>
      api.delete<void>(`${computePoolsPath(labId)}/${poolId}`),
    onSuccess: () => {
      queryClient.invalidateQueries({ queryKey: computeKeys.pools(labId) })
      queryClient.invalidateQueries({ queryKey: computeKeys.summary(labId) })
      queryClient.invalidateQueries({ queryKey: computeKeys.identities(labId) })
    },
  })
}

/**
 * Create a compute identity. The response carries its one-time enrollment token —
 * it is never retrievable again, so callers must surface it immediately
 * and must not persist it.
 */
export function useCreateComputeIdentity(labId: string) {
  const queryClient = useQueryClient()
  return useMutation({
    mutationFn: (input: CreateComputeIdentityInput) =>
      api.post<ComputeIdentity>(computeIdentitiesPath(labId), input),
    // Purge the one-time token from the mutation cache as soon as the
    // observer detaches instead of waiting out the default gc window.
    gcTime: 0,
    onSuccess: () => {
      queryClient.invalidateQueries({ queryKey: computeKeys.pools(labId) })
      queryClient.invalidateQueries({ queryKey: computeKeys.identities(labId) })
      queryClient.invalidateQueries({ queryKey: computeKeys.summary(labId) })
    },
  })
}

/**
 * Revoke a compute identity. Endpoints enrolled through it can no longer
 * claim work; the durable identity remains available for audit history.
 */
export function useRevokeComputeIdentity(labId: string) {
  const queryClient = useQueryClient()
  return useMutation({
    mutationFn: (identityId: string) =>
      api.delete<ComputeIdentity>(`${computeIdentitiesPath(labId)}/${identityId}`),
    onSuccess: () => {
      queryClient.invalidateQueries({ queryKey: computeKeys.pools(labId) })
      queryClient.invalidateQueries({ queryKey: computeKeys.identities(labId) })
      queryClient.invalidateQueries({ queryKey: computeKeys.summary(labId) })
    },
  })
}

/**
 * Rotate a compute identity's enrollment token. The response carries the new token
 * exactly once — it is never retrievable again, so callers must surface it
 * immediately and must not persist it.
 */
export function useRotateComputeIdentityToken(labId: string) {
  const queryClient = useQueryClient()
  return useMutation({
    mutationFn: (identityId: string) =>
      api.post<ComputeIdentity>(`${computeIdentitiesPath(labId)}/${identityId}/token`),
    // Purge the one-time token from the mutation cache as soon as the
    // observer detaches instead of waiting out the default gc window.
    gcTime: 0,
    onSuccess: () => {
      queryClient.invalidateQueries({ queryKey: computeKeys.summary(labId) })
      queryClient.invalidateQueries({ queryKey: computeKeys.identities(labId) })
    },
  })
}
