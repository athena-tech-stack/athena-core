import {
  WorkspaceConnectionStatus, type LiveNotification as NotificationMessage, type WorkspaceStatus,
} from './generated/proto/athena/notification/v1/notification_pb'
import { protoTimestampIso } from './protoTimestamp'

export function workspaceConnectionStatus(value: WorkspaceConnectionStatus) {
  switch (value) {
    case WorkspaceConnectionStatus.CONNECTED: return 'connected' as const
    case WorkspaceConnectionStatus.RECONNECTING: return 'reconnecting' as const
    case WorkspaceConnectionStatus.DISCONNECTED: return 'disconnected' as const
    default: throw new Error('Workspace connection status is unspecified')
  }
}

export function workspaceStatus(value: WorkspaceStatus) {
  if (!value.readiness) throw new Error('Workspace readiness is missing')
  return {
    type: 'workspace_status' as const, lab_id: value.labId, workspace_id: value.workspaceId,
    status: workspaceConnectionStatus(value.status),
    last_seen_at: value.lastSeenAt ? protoTimestampIso(value.lastSeenAt) : null,
    is_dirty: value.isDirty, last_commit_sha: value.lastCommitSha ?? null, branch_name: value.branchName ?? null,
    connected_daemon_count: value.connectedDaemons.length,
    connected_daemons: value.connectedDaemons.map((host) => {
      if (host.connectionGeneration > BigInt(Number.MAX_SAFE_INTEGER)) throw new Error('Workspace generation exceeds browser exact integer range')
      return { compute_endpoint_id: host.computeEndpointId, compute_pool_id: host.computePoolId,
        connection_generation: Number(host.connectionGeneration), name: host.name, machine_id: host.machineId,
        local_path: host.localPath, current_branch: host.currentBranch ?? null, last_commit_sha: host.lastCommitSha ?? null,
        is_dirty: host.isDirty, is_selected_surface: host.isSelectedSurface,
        is_preferred_host: host.isPreferredHost, is_active_host: host.isActiveHost }
    }),
    readiness: { has_active_host: value.readiness.hasActiveHost, status_label: value.readiness.statusLabel },
  }
}

export function notificationMessage(value: NotificationMessage) {
  const { notification } = value
  switch (notification.case) {
    case 'workspaceStatus': return workspaceStatus(notification.value)
    case 'workspaceStatusInvalidated': return { type: 'workspace_status_invalidated' as const,
      lab_id: notification.value.labId, workspace_id: notification.value.workspaceId }
    case 'sessionCollectionInvalidated': return { type: 'session_collection_invalidated' as const,
      lab_id: notification.value.labId, session_id: notification.value.sessionId }
    case 'discoveryProjectionUpdated': return { type: 'discovery_projection_updated' as const,
      lab_id: notification.value.labId, source_id: notification.value.sourceId }
    case 'notesInvalidated': return { type: 'notes_invalidated' as const,
      lab_id: notification.value.labId, note_id: notification.value.noteId }
    case 'computeStatus': return { type: 'compute_status' as const,
      compute_pool_id: notification.value.computePoolId, compute_endpoint_id: notification.value.computeEndpointId ?? null }
    case 'runCreated': return { type: 'run_created' as const, run_id: notification.value.runId }
    case 'runStatus': return { type: 'run_status' as const, run_id: notification.value.runId }
    case 'runDeleted': return { type: 'run_deleted' as const, run_id: notification.value.runId }
    default: throw new Error('Notification omitted its variant')
  }
}

export type LiveNotification = ReturnType<typeof notificationMessage>
