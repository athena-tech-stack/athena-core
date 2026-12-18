import type { RunSummary } from '@/types'

type RunPlanFacts = Pick<RunSummary, 'node_count' | 'preparation_failed' | 'started_at' | 'status'>

export function runPreparationFailed(run: RunPlanFacts): boolean {
  if (typeof run.preparation_failed === 'boolean') {
    return run.preparation_failed
  }
  return run.node_count === null
    && run.status === 'failed'
    && run.started_at === null
}

export function runPlanSummary(
  run: RunPlanFacts,
): string {
  if (run.node_count !== null) {
    return `${run.node_count} ${run.node_count === 1 ? 'node' : 'nodes'}`
  }
  if (runPreparationFailed(run)) {
    return 'Preparation failed'
  }
  return run.status === 'preparing'
    ? 'Preparing graph'
    : 'Execution plan unavailable'
}
