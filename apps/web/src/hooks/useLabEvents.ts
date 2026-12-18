import { useCallback, useEffect, useMemo, useRef } from 'react'
import { useQueryClient } from '@tanstack/react-query'
import { notificationMessage } from '@/api/notificationAdapter'
import { computeKeys, runKeys, workspaceKeys } from '@/api/queryKeys'
import {
  createRunStatusInvalidator,
  invalidateRunListQueries,
  invalidateRunPreviewQueries,
  reconcileDeletedRunCaches,
} from '@/api/runCache'
import {
  invalidateWorkspaceAttachmentQueries,
  invalidateAttachmentDiscoveryQueries,
  invalidateSessionDeletePreviewQueries,
} from '@/api/sessionCache'
import { noteKeys } from '@/api/notes'
import { referenceKeys } from '@/api/references'
import { sessionKeys } from '@/api/sessionKeys'
import { useGrpcStream } from '@/hooks/useGrpcStream'
import { NotificationService, type WatchNotificationsResponse } from '@/api/generated/proto/athena/notification/v1/notification_pb'
import {
  LabNotificationType,
} from '@/types'

const COMPUTE_STATUS_INVALIDATION_DELAY_MS = 500

export interface LabRunDeletedEvent {
  kind: 'deleted'
  runId: string
}

export type LabRunRemovalEvent = LabRunDeletedEvent

export interface LabRunRemovalSignal {
  deliveryId: number
  event: LabRunRemovalEvent
}

interface UseLabEventsOptions {
  onRunDeleted?: (event: LabRunDeletedEvent) => void
}

/**
 * Subscribe to lab-level notifications for run lifecycle, compute,
 * and workspace invalidation events.
 */
export function useLabEvents(
  labId: string | undefined,
  {
    onRunDeleted,
  }: UseLabEventsOptions = {},
) {
  const queryClient = useQueryClient()
  const runStatusInvalidator = useMemo(() => createRunStatusInvalidator(queryClient), [queryClient])
  const computeInvalidationTimeoutRef = useRef<number | null>(null)

  useEffect(() => () => {
    runStatusInvalidator.cancel()
    if (computeInvalidationTimeoutRef.current !== null) {
      window.clearTimeout(computeInvalidationTimeoutRef.current)
      computeInvalidationTimeoutRef.current = null
    }
  }, [labId, runStatusInvalidator])

  const handleEvent = useCallback((event: WatchNotificationsResponse) => {
    try {
      if (!event.notification) return
      const data = notificationMessage(event.notification)

      if (data.type === LabNotificationType.NOTES_INVALIDATED && data.lab_id === labId) {
        void queryClient.invalidateQueries({ queryKey: noteKeys.lab(data.lab_id) })
        void queryClient.invalidateQueries({ queryKey: referenceKeys.lab(data.lab_id) })
      }

      if (data.type === LabNotificationType.RUN_CREATED) {
        queryClient.invalidateQueries({ queryKey: runKeys.lists(labId) })
        if (labId) {
          invalidateSessionDeletePreviewQueries(queryClient, labId)
        }
      }

      if (data.type === LabNotificationType.RUN_DELETED) {
        const runId = data.run_id
        reconcileDeletedRunCaches(queryClient, [runId])
        invalidateRunListQueries(queryClient)
        if (labId) {
          invalidateRunPreviewQueries(queryClient, labId)
          invalidateSessionDeletePreviewQueries(queryClient, labId)
        }
        onRunDeleted?.({
          kind: 'deleted',
          runId,
        })
      }

      if (data.type === LabNotificationType.RUN_STATUS) {
        const runId = data.run_id
        // Notifications signal freshness; only complete server snapshots write Run data.
        runStatusInvalidator.schedule(runId)

        if (labId) {
          invalidateSessionDeletePreviewQueries(queryClient, labId)
        }
      }

      if (data.type === LabNotificationType.COMPUTE_STATUS) {
        // Coalesce bursts of compute_status events into a single delayed
        // refetch instead of one invalidation per event.
        if (labId && computeInvalidationTimeoutRef.current == null) {
          computeInvalidationTimeoutRef.current = window.setTimeout(() => {
            computeInvalidationTimeoutRef.current = null
            queryClient.invalidateQueries({ queryKey: computeKeys.summary(labId) })
            // Workspace topology owns the live daemon/mount generations used
            // by the session preparation fingerprint. Compute revocation,
            // retirement, and disconnect events must refresh that topology too.
            queryClient.invalidateQueries({ queryKey: workspaceKeys.list(labId) })
          }, COMPUTE_STATUS_INVALIDATION_DELAY_MS)
        }
      }

      if (data.type === LabNotificationType.WORKSPACE_STATUS_INVALIDATED) {
        const payload = data
        if (payload && payload.lab_id === labId) {
          queryClient.invalidateQueries({ queryKey: workspaceKeys.list(payload.lab_id) })
          invalidateWorkspaceAttachmentQueries(queryClient, payload.lab_id, payload.workspace_id)
          invalidateRunPreviewQueries(queryClient, payload.lab_id)
        }
      }

      if (data.type === LabNotificationType.SESSION_COLLECTION_INVALIDATED) {
        const sessionQueries = { queryKey: sessionKeys.sessions(data.lab_id) }
        // Invalidation alone reuses an initial read with no cached snapshot.
        void queryClient.cancelQueries(sessionQueries).then(() =>
          queryClient.invalidateQueries(sessionQueries),
        )
        invalidateAttachmentDiscoveryQueries(queryClient, data.lab_id, null)
        invalidateRunPreviewQueries(queryClient, data.lab_id)
      }

    } catch (err) {
      console.error('[LabEvents] Event handling error:', err)
    }
  }, [labId, onRunDeleted, queryClient, runStatusInvalidator])

  const handleOpen = useCallback(async () => {
    // Lab notifications are ephemeral; recover changes missed while disconnected.
    if (labId) {
      void queryClient.invalidateQueries({ queryKey: noteKeys.lab(labId) })
      void queryClient.invalidateQueries({ queryKey: referenceKeys.lab(labId) })
      void queryClient.invalidateQueries({ queryKey: workspaceKeys.list(labId) })
      invalidateRunPreviewQueries(queryClient, labId)

      // Subscribe before refreshing Run lists and Session state in this lab. Cancel
      // older reads so a pre-subscription snapshot cannot satisfy the refresh.
      const runLists = { queryKey: runKeys.lists(labId) }
      // This prefix includes exact Sessions, their Agents and attachments.
      const sessionQueries = { queryKey: sessionKeys.sessions(labId) }
      await Promise.all([
        queryClient.cancelQueries(runLists),
        queryClient.cancelQueries(sessionQueries),
      ])
      await Promise.all([
        queryClient.invalidateQueries(runLists),
        queryClient.invalidateQueries(sessionQueries),
      ])
    }
  }, [labId, queryClient])

  return useGrpcStream({
    method: NotificationService.method.watchNotifications, scopeKey: labId ?? null,
    request: (scope) => ({ labId: scope }), onMessage: handleEvent, onOpen: handleOpen,
  })
}
