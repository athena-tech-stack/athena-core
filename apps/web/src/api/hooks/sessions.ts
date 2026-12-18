import type { JsonValue } from '@bufbuild/protobuf'
import { decodeSessionSummary } from '@/api/sessionAdapter'
import {
  useMutation,
  useQuery,
  useQueryClient,
} from '@tanstack/react-query'

import { api, apiFailure } from '../client'
import { RepoService } from '../generated/proto/athena/session/v1/session_service_pb'
import { grpcWebUnary } from '../grpcWeb'
import {
  invalidateAllSessionAttachmentQueries,
  invalidateAttachmentDiscoveryQueries,
  invalidateSessionDeletePreviewQueries,
} from '../sessionCache'
import { sessionKeys } from '../sessionKeys'
import { invalidateRunListQueries, invalidateRunPreviewQueries } from '../runCache'
import type {
  SessionDeletePreview,
  SessionDeleteResult,
  SessionSummary,
} from '@/types'

export {
  usePrepareSession,
  useReconcileSessionAttachment,
  useSelectSessionAttachmentBranch,
  useSessionAttachments,
} from './sessionAttachments'

export function useSessions(labId: string) {
  return useQuery({
    queryKey: sessionKeys.sessions(labId),
    queryFn: () => api.get<JsonValue[]>(`/v1/labs/${labId}/sessions`).then((values) => values.map(decodeSessionSummary)),
    enabled: !!labId,
  })
}

/** Cache confirmed absence as null; failed reads preserve the last known result. */
export function useSession(
  labId: string,
  sessionId: string | null,
  options?: { enabled?: boolean },
) {
  return useQuery({
    queryKey: sessionKeys.session(labId, sessionId),
    queryFn: async (): Promise<SessionSummary | null> => {
      try {
        return await api.get<JsonValue>(`/v1/labs/${labId}/sessions/${sessionId}`).then(decodeSessionSummary)
      } catch (error) {
        if (apiFailure(error)?.kind === 'not_found') return null
        throw error
      }
    },
    enabled: !!labId && !!sessionId && (options?.enabled ?? true),
  })
}

export interface SessionRepoSelectionInput {
  canonicalRef: string
  branchName: string
}

export interface SessionCreateInput {
  labId: string
  idempotencyKey: string
  title?: string | null
  repos: SessionRepoSelectionInput[]
}

export function useCreateSession() {
  const queryClient = useQueryClient()
  return useMutation({
    mutationFn: (data: SessionCreateInput) =>
      api.post<JsonValue>(`/labs/${data.labId}/sessions`, {
        idempotency_key: data.idempotencyKey,
        title: data.title ?? null,
        repos: data.repos.map((repo) => ({
          canonical_ref: repo.canonicalRef,
          branch_name: repo.branchName,
        })),
      }).then(decodeSessionSummary),
    onSuccess: (created, variables) => {
      queryClient.setQueryData<SessionSummary[]>(
        sessionKeys.sessions(variables.labId),
        (current) => {
          const existing = current ?? []
          if (existing.some((session) => session.id === created.id)) {
            return existing.map((session) => (session.id === created.id ? created : session))
          }
          return [...existing, created]
        },
      )
      queryClient.invalidateQueries({ queryKey: sessionKeys.sessions(variables.labId) })
      invalidateAllSessionAttachmentQueries(queryClient, variables.labId)
    },
  })
}

export function useAppendSessionAttachments() {
  const queryClient = useQueryClient()
  return useMutation({
    mutationFn: (data: {
      labId: string
      sessionId: string
      idempotencyKey: string
      repos: SessionRepoSelectionInput[]
    }) =>
      api.post<JsonValue>(
        `/labs/${data.labId}/sessions/${data.sessionId}/attachments`,
        {
          idempotency_key: data.idempotencyKey,
          repos: data.repos.map((repo) => ({
            canonical_ref: repo.canonicalRef,
            branch_name: repo.branchName,
          })),
        },
      ).then(decodeSessionSummary),
    onSuccess: (_result, variables) => {
      invalidateAllSessionAttachmentQueries(queryClient, variables.labId)
      invalidateAttachmentDiscoveryQueries(queryClient, variables.labId, null)
      invalidateRunPreviewQueries(queryClient, variables.labId)
      invalidateSessionDeletePreviewQueries(
        queryClient,
        variables.labId,
        variables.sessionId,
      )
      queryClient.invalidateQueries({ queryKey: sessionKeys.sessions(variables.labId) })
    },
  })
}

export function useDeleteSessionAttachment() {
  const queryClient = useQueryClient()
  return useMutation({
    mutationFn: (data: {
      labId: string
      sessionId: string
      attachmentId: string
      operationId: string
    }) =>
      api.deleteJson<{
        attachment_id: string
        deleted: boolean
        idempotent_replay: boolean
      }>(
        `/labs/${data.labId}/sessions/${data.sessionId}/attachments/${data.attachmentId}`,
        { operation_id: data.operationId },
      ),
    onSuccess: (_result, variables) => {
      invalidateAllSessionAttachmentQueries(queryClient, variables.labId)
      invalidateAttachmentDiscoveryQueries(
        queryClient,
        variables.labId,
        variables.attachmentId,
      )
      invalidateRunPreviewQueries(queryClient, variables.labId)
      invalidateSessionDeletePreviewQueries(
        queryClient,
        variables.labId,
        variables.sessionId,
      )
      queryClient.invalidateQueries({ queryKey: sessionKeys.sessions(variables.labId) })
    },
  })
}

export function useSessionDeletePreview(
  labId: string,
  sessionId: string | null,
  options?: { enabled?: boolean },
) {
  return useQuery({
    queryKey: sessionKeys.deletePreview(labId, sessionId),
    queryFn: () =>
      api.get<SessionDeletePreview>(`/labs/${labId}/sessions/${sessionId}/delete-preview`),
    enabled: !!labId && !!sessionId && (options?.enabled ?? true),
  })
}

export function useDeleteSession() {
  const queryClient = useQueryClient()
  return useMutation({
    mutationFn: (data: {
      labId: string
      sessionId: string
      operationId: string
    }) =>
      api.deleteJson<SessionDeleteResult>(`/labs/${data.labId}/sessions/${data.sessionId}`, {
        operation_id: data.operationId,
      }),
    onSuccess: (_result, variables) => {
      queryClient.setQueryData<SessionSummary[]>(
        sessionKeys.sessions(variables.labId),
        (current) => current?.filter((session) => session.id !== variables.sessionId) ?? current,
      )
      queryClient.invalidateQueries({ queryKey: sessionKeys.sessions(variables.labId) })
      queryClient.removeQueries({
        queryKey: sessionKeys.session(variables.labId, variables.sessionId),
      })
      queryClient.removeQueries({
        queryKey: sessionKeys.deletePreview(variables.labId, variables.sessionId),
      })
      invalidateRunListQueries(queryClient, variables.labId)
      invalidateAllSessionAttachmentQueries(queryClient, variables.labId)
    },
  })
}

export async function createRepoBranch(labId: string, input: {
  canonical_ref: string
  name: string
  from_branch: string
  idempotency_key: string
}): Promise<{ canonical_ref: string; branch_name: string }> {
  const branch = await grpcWebUnary(RepoService.method.createRepoBranch, {
    labId,
    canonicalRef: input.canonical_ref,
    name: input.name,
    fromBranch: input.from_branch,
    idempotencyKey: input.idempotency_key,
  })
  return { canonical_ref: branch.canonicalRef, branch_name: branch.branchName }
}
