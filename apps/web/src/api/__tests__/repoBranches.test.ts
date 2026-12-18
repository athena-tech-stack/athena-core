import { beforeEach, describe, expect, it, vi } from 'vitest'
import { RepoBranchSource } from '../generated/proto/athena/session/v1/repo_pb'
import { RepoService } from '../generated/proto/athena/session/v1/session_service_pb'
import { repoBranchesQueryOptions } from '../repoBranches'
import { resolveSelectedBranchCommitSha } from '@/components/git/branchPickerUtils'
import { grpcWebUnary } from '../grpcWeb'

vi.mock('../grpcWeb', () => ({ grpcWebUnary: vi.fn() }))
const rpc = vi.mocked(grpcWebUnary)

describe('repository branch picker', () => {
  beforeEach(() => rpc.mockReset())

  it('merges branch names once and displays only published commits', async () => {
    rpc.mockResolvedValueOnce({ source: RepoBranchSource.PUBLISHED, branches: [
      { name: 'main', commitSha: 'published-sha' },
      { name: 'published-only', commitSha: 'other-sha' },
    ] } as never)
    rpc.mockResolvedValueOnce({ source: RepoBranchSource.ORIGIN, branches: [
      { name: 'main', commitSha: 'origin-sha' },
      { name: 'remote-only', commitSha: 'remote-sha' },
    ] } as never)
    const result = await repoBranchesQueryOptions('lab', 'github.com/team/repo').queryFn()
    expect(rpc).toHaveBeenNthCalledWith(1, RepoService.method.listRepoBranches, {
      labId: 'lab', canonicalRef: 'github.com/team/repo', source: RepoBranchSource.PUBLISHED,
    })
    expect(rpc).toHaveBeenNthCalledWith(2, RepoService.method.listRepoBranches, {
      labId: 'lab', canonicalRef: 'github.com/team/repo', source: RepoBranchSource.ORIGIN,
    })
    expect(result).toEqual({ branches: [
      { name: 'main', heads: [{ source: 'published', commit_sha: 'published-sha' }] },
      { name: 'published-only', heads: [{ source: 'published', commit_sha: 'other-sha' }] },
      { name: 'remote-only', heads: [] },
    ] })
    expect(resolveSelectedBranchCommitSha({ branches: result.branches, selectedBranch: 'main' })).toBe('published-sha')
    expect(resolveSelectedBranchCommitSha({ branches: result.branches, selectedBranch: 'remote-only' })).toBeNull()
  })

  it('quietly falls back to published branches when origin is unavailable', async () => {
    rpc.mockResolvedValueOnce({ source: RepoBranchSource.PUBLISHED, branches: [{ name: 'main', commitSha: 'published-sha' }] } as never)
    rpc.mockRejectedValueOnce(new Error('No accessible endpoint'))
    expect(await repoBranchesQueryOptions('lab', 'repo').queryFn()).toEqual({
      branches: [{ name: 'main', heads: [{ source: 'published', commit_sha: 'published-sha' }] }],
    })
  })

  it('retains published branches when the remote list is empty', async () => {
    rpc.mockResolvedValueOnce({ source: RepoBranchSource.PUBLISHED, branches: [{ name: 'old', commitSha: 'sha' }] } as never)
    rpc.mockResolvedValueOnce({ source: RepoBranchSource.ORIGIN, branches: [] } as never)
    expect(await repoBranchesQueryOptions('lab', 'repo').queryFn()).toEqual({
      branches: [{ name: 'old', heads: [{ source: 'published', commit_sha: 'sha' }] }],
    })
  })

  it('shows remote names without commits when published reads fail', async () => {
    rpc.mockRejectedValueOnce(new Error('Published read failed'))
    rpc.mockResolvedValueOnce({ source: RepoBranchSource.ORIGIN, branches: [{ name: 'main', commitSha: 'origin-sha' }] } as never)
    expect(await repoBranchesQueryOptions('lab', 'repo').queryFn()).toEqual({ branches: [{ name: 'main', heads: [] }] })
  })

  it('rejects when a source mismatch leaves neither source usable', async () => {
    rpc.mockResolvedValueOnce({ source: RepoBranchSource.ORIGIN, branches: [{ name: 'wrong' }] } as never)
    rpc.mockRejectedValueOnce(new Error('offline'))
    await expect(repoBranchesQueryOptions('lab', 'repo').queryFn()).rejects.toThrow('Repository branch source mismatch')
  })
  it('propagates failure when both sources are unavailable', async () => {
    const error = new Error('Network unavailable')
    rpc.mockRejectedValueOnce(error)
    rpc.mockRejectedValueOnce(new Error('Origin unavailable'))
    await expect(repoBranchesQueryOptions('lab', 'repo').queryFn()).rejects.toBe(error)
  })

  it('accepts an empty successful source when the other source fails', async () => {
    rpc.mockRejectedValueOnce(new Error('Published unavailable'))
    rpc.mockResolvedValueOnce({ source: RepoBranchSource.ORIGIN, branches: [] } as never)
    expect(await repoBranchesQueryOptions('lab', 'repo').queryFn()).toEqual({ branches: [] })
  })

})
