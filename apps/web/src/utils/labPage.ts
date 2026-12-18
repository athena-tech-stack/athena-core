import type { Workspace } from '@/types'

export function hasActiveWorkspaceHost(workspace: Workspace | null | undefined): boolean {
  return workspace?.readiness.has_active_host ?? false
}
