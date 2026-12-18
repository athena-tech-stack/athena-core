import { useCallback } from 'react'
import { useQueryClient } from '@tanstack/react-query'
import { notificationMessage } from '@/api/notificationAdapter'
import { invalidateTeamLabsQueries, teamLabsQueryFilter } from '@/api/cacheInvalidation'
import { invalidateRunPreviewQueries } from '@/api/runCache'
import {
  invalidateAllSessionAttachmentQueries,
  invalidateAttachmentDiscoveryQueries,
  invalidateSessionDeletePreviewQueries,
} from '@/api/sessionCache'
import { sessionKeys } from '@/api/sessionKeys'
import { workspaceKeys } from '@/api/queryKeys'
import { useGrpcStream } from '@/hooks/useGrpcStream'
import { NotificationService, type WatchNotificationsResponse } from '@/api/generated/proto/athena/notification/v1/notification_pb'
import { LabNotificationType } from '@/types'
import {
  patchWorkspaceStatusCache,
} from '@/utils/workspaces'
import type { DiscoveryTarget } from '@/utils/discoveryTargets'

function discoveryTargetMatchesSource(
  target: DiscoveryTarget,
  sourceId: string,
): boolean {
  const [sourceKind, sourceValue] = sourceId.split(':', 2)
  if (sourceKind !== 'attachment' || !sourceValue) return false
  return (target.kind === 'attachment' && target.attachmentId === sourceValue)
    || (
      target.kind === 'attachment_collection'
      && target.attachmentIds.includes(sourceValue)
    )
}

/**
 * Subscribe once to user-level notifications shared by authenticated
 * desktop routes.
 */
export function useUserEvents() {
  const queryClient = useQueryClient()

  const handleEvent = useCallback(async (event: WatchNotificationsResponse) => {
    try {
      if (!event.notification) return
      const data = notificationMessage(event.notification)
      if (data.type === LabNotificationType.WORKSPACE_STATUS) {
        const payload = data
        if (payload) {
          await patchWorkspaceStatusCache(queryClient, payload)
        }
        invalidateTeamLabsQueries(queryClient)
      } else if (data.type === LabNotificationType.DISCOVERY_PROJECTION_UPDATED) {
        queryClient.invalidateQueries({
          predicate: (query) => {
            const key = query.queryKey
            if (key[0] !== 'discovery') return false
            if (key[1] && typeof key[1] === 'object') {
              const target = key[1] as DiscoveryTarget
              return target.labId === data.lab_id
                && discoveryTargetMatchesSource(target, data.source_id)
            }
            return false
          },
        })
      } else if (data.type === LabNotificationType.SESSION_COLLECTION_INVALIDATED) {
        // Attachment membership is caller-private. The server delivers those
        // changes and caller-private session policy on this user stream so no
        // peer's cache is invalidated.
        queryClient.invalidateQueries({
          queryKey: sessionKeys.sessions(data.lab_id),
          exact: true,
        })
        invalidateAllSessionAttachmentQueries(queryClient, data.lab_id)
        invalidateAttachmentDiscoveryQueries(queryClient, data.lab_id, null)
        invalidateRunPreviewQueries(queryClient, data.lab_id)
        invalidateSessionDeletePreviewQueries(
          queryClient,
          data.lab_id,
          data.session_id,
        )
      }
    } catch (err) {
      console.error('[UserEvents] Event handling error:', err)
    }
  }, [queryClient])

  const reconcileNotifications = useCallback(async () => {
    // Subscribe before refreshing snapshots; cancel reads that started before
    // the subscription so missed status transitions cannot leave stale caches.
    const workspaceQueries = { queryKey: workspaceKeys.root() }
    void queryClient.invalidateQueries({ queryKey: ['discovery'], refetchType: 'active' })
    await Promise.all([
      queryClient.cancelQueries(workspaceQueries),
      queryClient.cancelQueries(teamLabsQueryFilter),
    ])
    await Promise.all([
      queryClient.invalidateQueries(workspaceQueries),
      invalidateTeamLabsQueries(queryClient),
    ])
  }, [queryClient])

  return useGrpcStream({
    method: NotificationService.method.watchNotifications, scopeKey: 'user-notifications',
    request: () => ({}), onMessage: handleEvent, onOpen: reconcileNotifications,
  })
}
