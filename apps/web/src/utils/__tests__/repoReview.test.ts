import { parseRepoLocation } from '../repository'
import { describe, expect, it } from 'vitest'

import { buildRepoBranchLink, buildRepoCompareLink } from '../repoReview'

describe('repoReview', () => {
  it('parses canonical and remote-style repo identities', () => {
    expect(parseRepoLocation('github.com/acme/project')).toEqual({
      host: 'github.com',
      path: 'acme/project',
    })
    expect(parseRepoLocation('git@github.com:acme/project.git')).toEqual({
      host: 'github.com',
      path: 'acme/project',
    })
    expect(parseRepoLocation('https://github.com/acme/project.git')).toEqual({
      host: 'github.com',
      path: 'acme/project',
    })
  })

  it('builds GitHub compare URLs from exact base and head refs', () => {
    expect(buildRepoCompareLink({
      repoUrl: 'https://github.com/acme/project.git',
      baseRef: 'rootcmt-1234',
      headRef: 'childcmt-5678',
    })).toEqual({
      provider: 'github',
      label: 'GitHub',
      url: 'https://github.com/acme/project/compare/rootcmt-1234...childcmt-5678',
    })
  })

  it('builds GitHub branch URLs without losing branch path segments', () => {
    expect(buildRepoBranchLink({
      repoUrl: 'git@github.com:acme/project.git',
      branch: 'candidate/runtime',
    })).toEqual({
      provider: 'github',
      label: 'GitHub',
      url: 'https://github.com/acme/project/tree/candidate/runtime',
    })
  })

  it('returns null for unsupported providers', () => {
    expect(buildRepoCompareLink({
      repoUrl: 'gitlab.com/acme/project',
      baseRef: 'rootcmt-1234',
      headRef: 'childcmt-5678',
    })).toBeNull()
    expect(buildRepoBranchLink({
      repoUrl: 'gitlab.com/acme/project',
      branch: 'candidate/runtime',
    })).toBeNull()
  })
})
