import { parseRepoLocation } from './repository'

export interface RepoLink {
  provider: 'github'
  label: string
  url: string
}

export function buildRepoCompareLink({
  repoUrl,
  baseRef,
  headRef,
}: {
  repoUrl: string | null | undefined
  baseRef: string | null | undefined
  headRef: string | null | undefined
}): RepoLink | null {
  const location = parseRepoLocation(repoUrl)
  const normalizedBase = String(baseRef ?? '').trim()
  const normalizedHead = String(headRef ?? '').trim()
  if (!location || !normalizedBase || !normalizedHead) return null

  if (location.host === 'github.com') {
    return {
      provider: 'github',
      label: 'GitHub',
      url: `https://${location.host}/${location.path}/compare/${encodeURIComponent(normalizedBase)}...${encodeURIComponent(normalizedHead)}`,
    }
  }

  return null
}

export function buildRepoPullRequestLink({
  repoUrl,
  baseBranch,
  headBranch,
}: {
  repoUrl: string | null | undefined
  baseBranch: string | null | undefined
  headBranch: string | null | undefined
}): RepoLink | null {
  const location = parseRepoLocation(repoUrl)
  const normalizedBase = String(baseBranch ?? '').trim()
  const normalizedHead = String(headBranch ?? '').trim()
  if (!location || !normalizedBase || !normalizedHead) return null

  if (location.host === 'github.com') {
    return {
      provider: 'github',
      label: 'GitHub',
      url: `https://${location.host}/${location.path}/compare/${encodeURIComponent(normalizedBase)}...${encodeURIComponent(normalizedHead)}?expand=1`,
    }
  }

  return null
}

export function buildRepoBranchLink({
  repoUrl,
  branch,
}: {
  repoUrl: string | null | undefined
  branch: string | null | undefined
}): RepoLink | null {
  const location = parseRepoLocation(repoUrl)
  const normalizedBranch = String(branch ?? '').trim()
  if (!location || !normalizedBranch) return null

  if (location.host === 'github.com') {
    const branchPath = normalizedBranch.split('/').map(encodeURIComponent).join('/')
    return {
      provider: 'github',
      label: 'GitHub',
      url: `https://${location.host}/${location.path}/tree/${branchPath}`,
    }
  }

  return null
}
