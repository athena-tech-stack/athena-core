import type { QueryClient } from '@tanstack/react-query'

import type { SessionAttachmentSummary } from '@/types'

import { sessionKeys } from './sessionKeys'

export function invalidateSessionAttachmentQueries(
  queryClient: QueryClient,
  labId: string,
  sessionId: string | null,
) {
  queryClient.invalidateQueries({
    queryKey: sessionKeys.sessionAttachmentsRoot(labId, sessionId),
  })
}

export function invalidateAllSessionAttachmentQueries(
  queryClient: QueryClient,
  labId: string,
) {
  queryClient.invalidateQueries({
    predicate: (query) => sessionKeys.isSessionAttachmentsKey(query.queryKey, labId),
  })
}

/** Workspace changes affect only sessions that use that workspace. */
export function invalidateWorkspaceAttachmentQueries(
  queryClient: QueryClient,
  labId: string,
  workspaceId: string,
) {
  queryClient.invalidateQueries({
    predicate: (query) => {
      if (!sessionKeys.isSessionAttachmentsKey(query.queryKey, labId)) return false
      const attachments = query.state.data as SessionAttachmentSummary[] | undefined
      // Before the first snapshot, membership is unknown and must be reconciled.
      return attachments === undefined || attachments.some(attachment => attachment.workspace_id === workspaceId)
    },
  })
}

export function invalidateAttachmentDiscoveryQueries(
  queryClient: QueryClient,
  labId: string,
  attachmentId: string | null,
) {
  queryClient.invalidateQueries({
    predicate: (query) => {
      const [scope, rawTarget] = query.queryKey
      if (scope !== 'discovery' || !rawTarget || typeof rawTarget !== 'object') return false
      const target = rawTarget as {
        kind?: unknown
        labId?: unknown
        attachmentId?: unknown
        attachmentIds?: unknown
      }
      if (target.labId !== labId) return false
      if (target.kind === 'attachment') {
        return attachmentId === null || target.attachmentId === attachmentId
      }
      return target.kind === 'attachment_collection'
        && (attachmentId === null
          || (Array.isArray(target.attachmentIds) && target.attachmentIds.includes(attachmentId)))
    },
  })
}

export function invalidateSessionDeletePreviewQueries(
  queryClient: QueryClient,
  labId: string,
  sessionId?: string | null,
) {
  queryClient.invalidateQueries({
    predicate: (query) => sessionKeys.isDeletePreviewKey(query.queryKey, labId, sessionId),
  })
}

export function updateSessionAttachmentCaches(
  queryClient: QueryClient,
  labId: string,
  sessionId: string | null,
  updater: (
    current: SessionAttachmentSummary[] | undefined,
  ) => SessionAttachmentSummary[] | undefined,
) {
  queryClient.setQueriesData<SessionAttachmentSummary[]>(
    { queryKey: sessionKeys.sessionAttachmentsRoot(labId, sessionId) },
    updater,
  )
}
