import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query'

import { api } from '../client'
import { invalidateRunPreviewQueries } from '../runCache'
import {
  invalidateAllSessionAttachmentQueries,
  invalidateAttachmentDiscoveryQueries,
  updateSessionAttachmentCaches,
} from '../sessionCache'
import { sessionKeys } from '../sessionKeys'
import type { SessionAttachmentSummary } from '@/types'

export function useSessionAttachments(
  labId: string,
  sessionId: string | null,
  options?: { enabled?: boolean }
) {
  return useQuery({
    queryKey: sessionKeys.sessionAttachments(labId, sessionId),
    queryFn: ({ signal }) =>
      api.get<SessionAttachmentSummary[]>(
        `/labs/${labId}/sessions/${sessionId}/attachments`,
        undefined,
        { signal },
      ),
    enabled: !!labId && !!sessionId && (options?.enabled ?? true),
  })
}

export function usePrepareSession() {
  const queryClient = useQueryClient()
  return useMutation({
    mutationFn: (data: {
      labId: string
      sessionId: string
    }) =>
      api.post<SessionAttachmentSummary[]>(
        `/labs/${data.labId}/sessions/${data.sessionId}/prepare`,
        {},
      ),
    onSuccess: (result, variables) => {
      updateSessionAttachmentCaches(
        queryClient,
        variables.labId,
        variables.sessionId,
        () => result,
      )
      invalidateAttachmentDiscoveryQueries(queryClient, variables.labId, null)
    },
  })
}

export function useSelectSessionAttachmentBranch() {
  const queryClient = useQueryClient()
  return useMutation({
    mutationFn: (data: {
      labId: string
      sessionId: string
      attachmentId: string
      branchName: string
      expectedVersion: number
    }) =>
      api.put<SessionAttachmentSummary>(
        `/labs/${data.labId}/sessions/${data.sessionId}/attachments/${data.attachmentId}/selection`,
        {
          branch_name: data.branchName,
          expected_version: data.expectedVersion,
        },
      ),
    onSuccess: (result, variables) => {
      updateSessionAttachmentCaches(
        queryClient,
        variables.labId,
        variables.sessionId,
        (current) =>
          current?.map((item) => (
            item.attachment_id === result.attachment_id ? result : item
          )) ?? current,
      )
      invalidateAttachmentDiscoveryQueries(
        queryClient,
        variables.labId,
        variables.attachmentId,
      )
      invalidateRunPreviewQueries(queryClient, variables.labId)
    },
  })
}

export function useReconcileSessionAttachment() {
  const queryClient = useQueryClient()
  return useMutation({
    mutationFn: (data: {
      labId: string
      sessionId: string
      attachmentId: string
      expectedVersion: number
      mode: 'ff_only' | 'rebase' | 'merge'
      expectedRemoteHeadSha?: string | null
    }) =>
      api.post<SessionAttachmentSummary>(
        `/labs/${data.labId}/sessions/${data.sessionId}/attachments/${data.attachmentId}/reconcile`,
        {
          expected_selection_version: data.expectedVersion,
          mode: data.mode,
          expected_remote_head_sha: data.expectedRemoteHeadSha ?? null,
        },
      ),
    onSuccess: (result, variables) => {
      updateSessionAttachmentCaches(
        queryClient,
        variables.labId,
        variables.sessionId,
        (current) =>
          current?.map((item) => (item.attachment_id === result.attachment_id ? result : item))
          ?? current,
      )
      invalidateAllSessionAttachmentQueries(queryClient, variables.labId)
    },
  })
}
