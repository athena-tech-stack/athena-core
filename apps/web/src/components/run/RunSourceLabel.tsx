import { GitBranch, GitCommitHorizontal } from 'lucide-react'

import type { RunSummary } from '@/types'
import { runSourceRef } from '@/utils/runSource'

interface RunSourceLabelProps {
  run: Pick<RunSummary, 'launch_source'>
  compactBranch?: boolean
}

function compactBranchName(branchName: string): string {
  const [prefix, sessionId, ...rest] = branchName.split('/')
  return prefix === 'session' && sessionId && rest.length > 0
    ? `session/${sessionId.slice(0, 5)}`
    : branchName
}

export default function RunSourceLabel({ run, compactBranch = false }: RunSourceLabelProps) {
  const ref = runSourceRef(run)
  const value = ref.kind === 'branch' ? ref.branch_name : ref.commit_sha
  const label = ref.kind === 'commit'
    ? ref.commit_sha.slice(0, 7)
    : compactBranch ? compactBranchName(ref.branch_name) : ref.branch_name
  const title = `${ref.kind === 'branch' ? 'Branch' : 'Commit'}: ${value}`
  const Icon = ref.kind === 'branch' ? GitBranch : GitCommitHorizontal

  return (
    <span
      className="flex min-w-0 items-center gap-1 font-mono"
      title={title}
      aria-label={title}
    >
      <Icon className="w-3 h-3 flex-shrink-0" aria-hidden="true" />
      <span className="truncate">{label}</span>
    </span>
  )
}
