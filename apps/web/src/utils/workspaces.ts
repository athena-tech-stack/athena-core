import type { QueryClient } from '@tanstack/react-query'
import { workspaceKeys } from '@/api/queryKeys'

import type {
  Workspace,
  WorkspaceStatusPayload,
} from '@/types'

export interface WorkspaceListData {
  workspaces: Workspace[]
  total: number
}

export function workspaceHasConnectedDaemon(
  workspace: Pick<Workspace, 'connected_daemon_count'>,
): boolean {
  return workspace.connected_daemon_count > 0
}

export function applyWorkspaceStatusUpdate(
  old: WorkspaceListData | undefined,
  payload: WorkspaceStatusPayload,
): WorkspaceListData | undefined {
  if (!old) return old

  return {
    ...old,
    workspaces: old.workspaces.map((workspace) => {
      if (workspace.id !== payload.workspace_id) return workspace

      return {
        ...workspace,
        status: payload.status,
        last_seen_at: payload.last_seen_at,
        is_dirty: payload.is_dirty,
        last_commit_sha: payload.last_commit_sha,
        current_branch: payload.branch_name,
        connected_daemon_count: payload.connected_daemon_count,
        connected_daemons: payload.connected_daemons,
        readiness: payload.readiness,
      }
    }),
  }
}

export async function patchWorkspaceStatusCache(
  queryClient: QueryClient,
  payload: WorkspaceStatusPayload,
): Promise<boolean> {
  const queryKey = workspaceKeys.list(payload.lab_id)
  const state = queryClient.getQueryState<WorkspaceListData>(queryKey)
  if (!state) return false

  // Await cancellation/settlement so even a response finishing this tick commits
  // before the newer event. Notification callbacks apply these patches in wire order.
  const snapshotPending = state.fetchStatus !== 'idle'
  if (snapshotPending) await queryClient.cancelQueries({ queryKey, exact: true })
  queryClient.setQueryData(
    queryKey,
    (old: WorkspaceListData | undefined) => applyWorkspaceStatusUpdate(old, payload),
  )
  if (snapshotPending) void queryClient.invalidateQueries({ queryKey, exact: true })
  return true
}
