import type { RepoBranchOption } from '@/api/repoBranches'

export const BRANCH_PICKER_DATA_ATTRIBUTE = 'data-branch-picker'

export function shortBranchCommit(commitSha: string | null | undefined): string {
  return commitSha ? commitSha.slice(0, 7) : ''
}

export function resolveSelectedBranchCommitSha({
  currentBranch,
  lastCommitSha,
  branches,
  selectedBranch,
}: {
  currentBranch?: string | null
  lastCommitSha?: string | null
  branches: RepoBranchOption[]
  selectedBranch: string
}): string | null {
  const selected = branches.find((branch) => branch.name === selectedBranch)
  const published = selected?.heads.find((head) => head.source === 'published')
  if (published) return published.commit_sha
  if (currentBranch === selectedBranch && lastCommitSha) return lastCommitSha
  return null
}
