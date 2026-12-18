import { describe, expect, it } from 'vitest'
import { parseRepoLocation, repoDisplayName } from '../repository'

describe('repository identity presentation', () => {
  it.each([
    'https://github.com/acme/project.git/',
    'ssh://git@github.com/acme/project.git',
    'git@github.com:acme/project.git/',
    'github.com/acme/project/',
  ])('uses one normalized location for %s', remote => {
    expect(parseRepoLocation(remote)).toEqual({ host: 'github.com', path: 'acme/project' })
    expect(repoDisplayName(remote)).toBe('project')
  })
  it('handles empty and unparseable names explicitly', () => {
    expect(repoDisplayName('  ')).toBeNull()
    expect(parseRepoLocation('project')).toBeNull()
    expect(repoDisplayName('project')).toBe('project')
  })
})
