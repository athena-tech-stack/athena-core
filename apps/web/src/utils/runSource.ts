import type { RunLaunchSource, RunPublishedRefSelector, RunSummary } from '@/types'

type RunWithLaunchSource = Pick<RunSummary, 'launch_source'>

export function runSourceWorkspaceId(run: RunWithLaunchSource): string | null {
  return run.launch_source.kind === 'attachment'
    ? run.launch_source.workspace_id
    : null
}

export function runSourceRef(run: RunWithLaunchSource): RunPublishedRefSelector {
  const source = run.launch_source
  return source.kind === 'attachment'
    ? { kind: 'branch', branch_name: source.branch_name }
    : source.requested_ref
}

export function runSourceBranchName(run: RunWithLaunchSource): string | null {
  const ref = runSourceRef(run)
  return ref.kind === 'branch' ? ref.branch_name : null
}

export function runSourceIsDirty(run: RunWithLaunchSource): boolean {
  const source: RunLaunchSource = run.launch_source
  return source.kind === 'attachment'
    && source.revision.state === 'preparing'
    && source.revision.is_dirty
}
