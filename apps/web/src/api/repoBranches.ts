import { RepoBranchSource } from './generated/proto/athena/session/v1/repo_pb'
import { RepoService } from './generated/proto/athena/session/v1/session_service_pb'
import { grpcWebUnary } from './grpcWeb'

export type BranchSource = 'published' | 'origin'
export interface RepoBranchOption {
  name: string
  heads: { source: BranchSource; commit_sha: string }[]
}
// Merge remote and published branch names, keeping either available source.
// Only Athena-published revisions are displayed, regardless of the name source.
export function repoBranchesQueryOptions(labId: string, canonicalRef: string) {
  return {
    queryKey: ['repo-branches', labId, canonicalRef] as const,
    queryFn: async () => {
      const sources = [
        { name: 'published', wire: RepoBranchSource.PUBLISHED },
        { name: 'origin', wire: RepoBranchSource.ORIGIN },
      ] as const
      const results = await Promise.allSettled(sources.map(async (source) => {
        const response = await grpcWebUnary(RepoService.method.listRepoBranches, {
          labId, canonicalRef, source: source.wire,
        })
        if (response.source !== source.wire) throw new Error('Repository branch source mismatch')
        return response.branches
      }))
      const [publishedResult, originResult] = results
      if (publishedResult.status === 'rejected' && originResult.status === 'rejected') {
        throw publishedResult.reason
      }
      const published = publishedResult.status === 'fulfilled' ? publishedResult.value : []
      const remote = originResult.status === 'fulfilled' ? originResult.value : []
      const names = new Set([...remote, ...published].map((branch) => branch.name))
      const publishedHeads = new Map(published.map((branch) => [branch.name, branch.commitSha]))
      const branches: RepoBranchOption[] = [...names].map((name) => {
        const commit = publishedHeads.get(name)
        return {
          name,
          heads: commit ? [{ source: 'published', commit_sha: commit }] : [],
        }
      })
      return { branches: branches.sort((a, b) => a.name.localeCompare(b.name)) }
    },
    refetchOnWindowFocus: false,
  }
}
