import { parseRepoLocation } from '@/utils/repository'
import { repoBranchesQueryOptions, type RepoBranchOption } from '@/api/repoBranches'
import { resolveSelectedBranchCommitSha } from '@/components/git/branchPickerUtils'
import LoadingSpinner from '@athena/frontend/LoadingSpinner'
import RetryButton from '@athena/frontend/RetryButton'
import { useEffect, useMemo, useState } from 'react'
import { useQueries, useQuery } from '@tanstack/react-query'
import { AlertCircle, ExternalLink, GitBranch } from 'lucide-react'

import { api, apiFailure } from '@/api/client'
import { workspaceKeys } from '@/api/queryKeys'
import {
  BranchPicker,
} from '@/components/git/BranchPicker'
import CenteredLoader from '@/components/ui/CenteredLoader'
import CollectionState from '@/components/ui/CollectionState'
import StandardDialog from '@/components/ui/StandardDialog'
import type { RunInspect, Workspace } from '@/types'
import { repoDisplayName } from '@/utils/repository'
import {
  buildRepoCompareLink,
  buildRepoPullRequestLink,
} from '@/utils/repoReview'
import { getRunInspectProvenanceNodes, type RunInspectProvenanceNode } from '@/utils/runInspect'
import {
  runSourceBranchName,
  runSourceIsDirty,
  runSourceWorkspaceId,
} from '@/utils/runSource'

interface RunBranchModalProps {
  open?: boolean
  run: RunInspect
  onClose: () => void
  onExited?: () => void
}

interface ProvenanceNode {
  id: string
  label: string
  detail: string | null
}

interface CommitGroup {
  key: string
  commitSha: string | null
  nodes: ProvenanceNode[]
}

interface RepoCard {
  key: string
  repoUrl: string | null
  displayRepo: string
  targetWorkspaceId: string | null
  sourceBranch: string | null
  seedBranch: string | null
  pullRequestSourceBranch: string | null
  isDirty: boolean
  commitGroups: CommitGroup[]
}

function repoIndicatorClass({
  repoCard,
  isLoading,
  hasBranches,
  error,
}: {
  repoCard: RepoCard
  isLoading: boolean
  hasBranches: boolean
  error: unknown
}): string {
  if (repoCard.isDirty) return 'bg-warning'
  if (!repoCard.targetWorkspaceId) {
    return 'bg-fg-subtle'
  }
  if (isLoading) return 'bg-athena-400'
  if (isDisconnectedRemoteBranchError(error)) return 'bg-fg-subtle'
  if (error) return 'bg-error'
  if (hasBranches) return 'bg-success/80'
  return 'bg-fg-subtle'
}

function shortCommit(commitSha: string | null | undefined): string {
  return commitSha ? commitSha.slice(0, 7) : 'unknown'
}

function repoIdFromCodeRef(repoId: string | null | undefined): string {
  const trimmed = String(repoId ?? '').trim()
  return trimmed || '__unknown__'
}

function defaultTargetBranch(
  branches: RepoBranchOption[],
  seedBranch: string | null,
): string | null {
  return seedBranch && branches.some((branch) => branch.name === seedBranch)
    ? seedBranch
    : null
}

function describeNode(node: RunInspectProvenanceNode): ProvenanceNode {
  const detail = node.entrypoint || node.file_path || null
  return {
    id: node.id,
    label: node.label,
    detail,
  }
}

function buildRepoCards(run: RunInspect, workspaces: Workspace[]): RepoCard[] {
  const orderedKeys: string[] = []
  const cards = new Map<string, RepoCard>()
  const unknownNodes: RunInspectProvenanceNode[] = []
  const rootRepoId = run.execution_plan_payload?.root_code_ref?.repo_url ?? null
  const rootRepoKey = repoIdFromCodeRef(rootRepoId)
  const workspaceById = new Map(workspaces.map((workspace) => [workspace.id, workspace]))
  const workspaceByRepoId = new Map(
    workspaces
      .filter((workspace) => !!workspace.repo_id)
      .map((workspace) => [workspace.repo_id!, workspace]),
  )
  const rootWorkspaceId = runSourceWorkspaceId(run)
  const rootWorkspace = rootWorkspaceId
    ? (workspaceById.get(rootWorkspaceId) ?? null)
    : null

  const ensureCard = (repoUrl: string | null) => {
    const key = repoIdFromCodeRef(repoUrl)
    if (cards.has(key)) {
      return cards.get(key)!
    }

    const card: RepoCard = {
      key,
      repoUrl,
      displayRepo: repoUrl || 'Unknown repo',
      targetWorkspaceId: null,
      sourceBranch: null,
      seedBranch: null,
      pullRequestSourceBranch: null,
      isDirty: false,
      commitGroups: [],
    }
    cards.set(key, card)
    orderedKeys.push(key)
    return card
  }

  for (const node of getRunInspectProvenanceNodes(run)) {
    const repoUrl = node.code_ref?.repo_url ?? null
    if (!repoUrl) {
      unknownNodes.push(node)
      continue
    }

    const card = ensureCard(repoUrl)
    const commitSha = node.code_ref?.commit_sha ?? null
    const groupKey = commitSha || '__unknown_commit__'
    let group = card.commitGroups.find((candidate) => candidate.key === groupKey)
    if (!group) {
      group = {
        key: groupKey,
        commitSha,
        nodes: [],
      }
      card.commitGroups.push(group)
    }
    group.nodes.push(describeNode(node))
  }

  if (unknownNodes.length > 0) {
    cards.set('__unknown_repo__', {
      key: '__unknown_repo__',
      repoUrl: null,
      displayRepo: 'Unknown repo provenance',
      targetWorkspaceId: null,
      sourceBranch: null,
      seedBranch: null,
      pullRequestSourceBranch: null,
      isDirty: false,
      commitGroups: [
        {
          key: '__unknown_repo_commit__',
          commitSha: null,
          nodes: unknownNodes.map(describeNode),
        },
      ],
    })
    orderedKeys.push('__unknown_repo__')
  }

  return orderedKeys
    .map((key) => cards.get(key))
    .filter((card): card is RepoCard => card !== undefined)
    .map((card) => {
      if (!card.repoUrl) {
        return card
      }
      const workspace = card.key === rootRepoKey
        ? (rootWorkspace ?? workspaceByRepoId.get(card.key) ?? null)
        : (workspaceByRepoId.get(card.key) ?? null)
      return {
        ...card,
        targetWorkspaceId: workspace?.id ?? null,
        sourceBranch: card.key === rootRepoKey
          ? runSourceBranchName(run)
          : null,
        seedBranch: card.key === rootRepoKey
          ? run.source_branch_seed_name
          : null,
        pullRequestSourceBranch: card.key === rootRepoKey && !runSourceIsDirty(run)
          ? runSourceBranchName(run)
          : null,
        isDirty: card.key === rootRepoKey && runSourceIsDirty(run),
      }
    })
}

function isDisconnectedRemoteBranchError(error: unknown): boolean {
  const code = apiFailure(error)?.code
  return code === 'no_visible_daemon' || code === 'daemon_unavailable'
}

function CommitGroupCard({
  repoCard,
  commitGroup,
  targetBranch,
  targetCommitSha,
}: {
  repoCard: RepoCard
  commitGroup: CommitGroup
  targetBranch: string | null
  targetCommitSha: string | null
}) {
  const matchesTarget = Boolean(
    commitGroup.commitSha
    && targetCommitSha
    && commitGroup.commitSha === targetCommitSha,
  )
  const compareLink = buildRepoCompareLink({
    repoUrl: repoCard.repoUrl,
    baseRef: targetCommitSha,
    headRef: commitGroup.commitSha,
  })
  const compareDisabledReason = matchesTarget
    ? 'This node group already matches the selected target commit.'
    : !commitGroup.commitSha
    ? 'This node group has no resolved commit SHA.'
    : !targetBranch
      ? 'Select a target branch first.'
      : !targetCommitSha
        ? 'The selected target branch has no resolved commit.'
      : compareLink === null
        ? 'External compare is only available for github.com repos right now.'
        : null

  return (
    <div className="px-3 py-2.5">
      <div className="flex flex-wrap items-center justify-between gap-2">
        <div className="min-w-0 flex flex-wrap items-center gap-x-2 gap-y-1">
          <div className="font-mono text-sm text-fg">
            {commitGroup.commitSha ?? 'Unknown commit'}
          </div>
          <div className="text-xs text-fg-muted">
            {commitGroup.nodes.length} node{commitGroup.nodes.length === 1 ? '' : 's'}
          </div>
        </div>
        <button
          type="button"
          disabled={!compareLink || matchesTarget}
          title={compareDisabledReason ?? `Compare ${shortCommit(commitGroup.commitSha)} against ${shortCommit(targetCommitSha)} (${targetBranch})`}
          aria-label={`Compare commit ${shortCommit(commitGroup.commitSha)} against target commit ${shortCommit(targetCommitSha)}`}
          onClick={() => {
            if (!compareLink || matchesTarget) return
            window.open(compareLink.url, '_blank', 'noopener,noreferrer')
          }}
          className={`btn-secondary btn-sm whitespace-nowrap ${!compareLink || matchesTarget ? 'cursor-not-allowed opacity-50' : ''}`}
        >
          <ExternalLink className="h-3.5 w-3.5" />
          Compare
        </button>
      </div>

      <div className="mt-2 overflow-hidden rounded-md border border-line/80 bg-bg-secondary/40">
        {commitGroup.nodes.map((node, index) => (
          <div
            key={`${commitGroup.key}:${node.id}`}
            className={index === 0 ? 'h-10 px-3' : 'h-10 border-t border-line/80 px-3'}
          >
            <div className="flex h-full items-center gap-2 overflow-hidden text-sm">
              <span className="truncate font-medium text-fg">{node.label}</span>
              {node.detail ? (
                <span className="truncate font-mono text-[11px] text-fg-muted">
                  ({node.detail})
                </span>
              ) : null}
            </div>
          </div>
        ))}
      </div>
    </div>
  )
}

export default function RunBranchModal({
  open = true,
  run,
  onClose,
  onExited,
}: RunBranchModalProps) {
  const [openBranchPickerRepoKey, setOpenBranchPickerRepoKey] = useState<string | null>(null)
  const [selectedTargetBranches, setSelectedTargetBranches] = useState<Record<string, string>>({})
  const workspacesQuery = useQuery({
    queryKey: workspaceKeys.list(run.lab_id),
    queryFn: () => api.get<{ workspaces: Workspace[]; total: number }>('/v1/workspaces', {
      lab_id: run.lab_id,
    }),
    enabled: open && !!run.lab_id,
    refetchOnWindowFocus: false,
  })
  const hasWorkspaceSnapshot = workspacesQuery.data !== undefined
  const workspaces = useMemo(
    () => workspacesQuery.data?.workspaces ?? [],
    [workspacesQuery.data?.workspaces],
  )
  const repoCards = useMemo(
    () => buildRepoCards(run, workspaces),
    [run, workspaces],
  )
  const branchQueries = useQueries({
    queries: repoCards.map((repoCard) => ({
      ...repoBranchesQueryOptions(run.lab_id, repoCard.repoUrl ?? ''),
      enabled: open && !!repoCard.targetWorkspaceId,
      refetchOnWindowFocus: false,
    })),
  })

  useEffect(() => {
    if (!open) {
      setOpenBranchPickerRepoKey(null)
      return
    }
    setSelectedTargetBranches({})
  }, [open, run.id])

  return (
    <StandardDialog
      open={open}
      title="Branch provenance"
      description="Review exact node commits and open pull requests against a target branch."
      icon={<GitBranch className="h-4 w-4" />}
      size="xl"
      onClose={onClose}
      onExited={onExited}
      footer={(
        <button type="button" onClick={onClose} className="btn-secondary btn-sm">
          Close
        </button>
      )}
    >
      {workspacesQuery.isLoading && !hasWorkspaceSnapshot ? (
        <CenteredLoader className="min-h-40" label="Loading branch provenance" />
      ) : workspacesQuery.isError && !hasWorkspaceSnapshot ? (
        <CollectionState
          kind="error"
          title="Unable to load branch provenance."
          onRetry={() => workspacesQuery.refetch()}
        />
      ) : repoCards.length === 0 ? (
        <div className="rounded-xl border border-line bg-bg-secondary px-4 py-5 text-sm text-fg-muted">
          {run.status === 'preparing'
            ? 'This run is still preparing its execution plan. Branch provenance appears after compilation finishes.'
            : 'This run does not have repo provenance available.'}
        </div>
      ) : (
        <div className="space-y-3 pr-1">
          {repoCards.map((repoCard, index) => {
            const branchQuery = branchQueries[index]
            const branchError = branchQuery?.error ?? null
            const branches = branchError ? [] : branchQuery?.data?.branches ?? []
            const hasBranchSnapshot = branchQuery?.data !== undefined && !branchError
            const selectedChoice = selectedTargetBranches[repoCard.key]
            const selectedTargetBranch = selectedChoice === undefined
              ? defaultTargetBranch(branches, repoCard.seedBranch)
              : branches.some((branch) => branch.name === selectedChoice) ? selectedChoice : null
            const selectedTargetCommitSha = resolveSelectedBranchCommitSha({
              branches, selectedBranch: selectedTargetBranch ?? '',
            })
            const repoUrlText = repoCard.repoUrl ?? null
            const parsedRepo = parseRepoLocation(repoUrlText)
            const repoTitle = repoUrlText ? repoDisplayName(repoUrlText) : repoCard.displayRepo
            const compareUnavailable = parsedRepo?.host !== 'github.com'
            const sourceBranch = repoCard.sourceBranch
            const pullRequestLink = selectedTargetBranch && repoCard.pullRequestSourceBranch !== selectedTargetBranch
              ? buildRepoPullRequestLink({
                  repoUrl: repoCard.repoUrl,
                  baseBranch: selectedTargetBranch,
                  headBranch: repoCard.pullRequestSourceBranch,
                })
              : null

            return (
              <div key={repoCard.key} className="flex items-start gap-3 rounded-lg border border-line bg-bg-secondary/50 p-3">
                <span
                  data-testid={`repo-indicator-${repoCard.key}`}
                  className={`mt-1.5 h-2 w-2 shrink-0 rounded-full ${repoIndicatorClass({
                    repoCard,
                    isLoading: !hasBranchSnapshot && !!(branchQuery?.isLoading || branchQuery?.isFetching),
                    hasBranches: branches.length > 0,
                    error: branchError,
                  })}`}
                  aria-hidden="true"
                />
                <div className="min-w-0 flex-1">
                  <div className="flex items-start justify-between gap-3">
                    <div className="min-w-0">
                      <div className="truncate text-sm font-medium text-fg">{repoTitle}</div>
                      {repoUrlText && repoUrlText !== repoTitle ? (
                        <div className="mt-1 truncate font-mono text-[11px] text-fg-muted">
                          {repoUrlText}
                        </div>
                      ) : null}
                    </div>
                    <div className="flex shrink-0 items-center gap-2">
                      {repoCard.isDirty ? (
                        <span className="rounded-full border border-line px-2 py-0.5 text-[10px] uppercase tracking-wide text-fg-muted">
                          dirty
                        </span>
                      ) : null}
                    </div>
                  </div>

                  <div className="mt-2 rounded-md border border-line bg-bg/50 px-2.5 py-2">
                    <div className="mb-1 text-[10px] uppercase tracking-wide text-fg-subtle">
                      Target branch
                    </div>

                    {!repoCard.targetWorkspaceId ? (
                      <div className="text-xs text-fg-muted">
                        Target-branch compare is unavailable because this repository is not synced.
                      </div>
                    ) : !hasBranchSnapshot && (branchQuery?.isLoading || branchQuery?.isFetching) ? (
                      <div className="flex items-center gap-2 text-xs text-athena-200">
                        <LoadingSpinner label="Loading branches" />
                      </div>
                    ) : branchError ? (
                      <div className="rounded-lg border border-line px-3 py-3 text-xs text-fg-muted">
                        <div className="flex items-start gap-2">
                          <AlertCircle className="mt-0.5 h-4 w-4 shrink-0" />
                          <div className="min-w-0 flex-1">
                            <div>Branches could not be loaded.</div>
                            <RetryButton
                              type="button"
                              onClick={() => branchQuery.refetch()}
                              className="mt-2 text-xs"
                            >

                              Retry
                            </RetryButton>
                          </div>
                        </div>
                      </div>
                    ) : branches.length === 0 ? (
                      <div className="text-xs text-fg-muted">
                        No available branches

                      </div>
                    ) : (
                      <BranchPicker
                        workspaceName={repoCard.displayRepo}
                        selectedBranch={selectedTargetBranch ?? ''}
                        placeholder="Choose target branch"
                        branches={branches}
                        onRetry={() => branchQuery.refetch()}
                        isOpen={openBranchPickerRepoKey === repoCard.key}
                        onDismiss={() => setOpenBranchPickerRepoKey(null)}
                        triggerAriaLabel={`Target branch for ${repoCard.displayRepo}`}
                        listboxLabel={`Target branch options for ${repoCard.displayRepo}`}
                        onToggle={() => {
                          setOpenBranchPickerRepoKey((current) => (
                            current === repoCard.key ? null : repoCard.key
                          ))
                        }}
                        onSelect={(branchName) => {
                          setSelectedTargetBranches((current) => ({
                            ...current,
                            [repoCard.key]: branchName,
                          }))
                          setOpenBranchPickerRepoKey(null)
                        }}
                      />
                    )}
                  </div>

                  {sourceBranch ? (
                    <div className="mt-2 flex min-w-0 items-center gap-1.5 text-xs text-fg-muted">
                      <GitBranch className="h-3 w-3 shrink-0" />
                      <span>Source branch</span>
                      <span className="min-w-0 truncate font-mono text-athena-400">{sourceBranch}</span>
                      {pullRequestLink ? (
                        <a
                          href={pullRequestLink.url}
                          target="_blank"
                          rel="noreferrer"
                          aria-label={`Create pull request from ${repoCard.pullRequestSourceBranch} into ${selectedTargetBranch}`}
                          className="ml-1 flex shrink-0 items-center gap-1 text-[10px] text-athena-400 transition-colors hover:text-athena-300"
                        >
                          <ExternalLink aria-hidden="true" className="h-3 w-3" />
                          Create PR
                        </a>
                      ) : null}
                    </div>
                  ) : null}
                  {compareUnavailable ? (
                    <div className={`${sourceBranch ? 'mt-1' : 'mt-2'} text-xs text-fg-muted`}>
                      External compare unavailable
                    </div>
                  ) : null}

                  <div className="mt-2 overflow-hidden rounded-md border border-line bg-bg/50">
                    {repoCard.commitGroups.length === 0 ? (
                      <div className="px-3 py-4 text-sm text-fg-muted">
                        No node-level provenance was recorded for this repo.
                      </div>
                    ) : (
                      <div className="divide-y divide-line">
                        {repoCard.commitGroups.map((commitGroup) => (
                          <CommitGroupCard
                            key={`${repoCard.key}:${commitGroup.key}`}
                            repoCard={repoCard}
                            commitGroup={commitGroup}
                            targetBranch={selectedTargetBranch}
                            targetCommitSha={selectedTargetCommitSha}
                          />
                        ))}
                      </div>
                    )}
                  </div>
                </div>
              </div>
            )
          })}
        </div>
      )}
    </StandardDialog>
  )
}
