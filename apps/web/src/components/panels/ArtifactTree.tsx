import type { RunOpenRequest } from '@/pages/lab/runsViewSurface'
import { formatBytes } from '@athena/frontend/format'
import LoadingSpinner from '@athena/frontend/LoadingSpinner'
import ReadFailure from '@athena/frontend/ReadFailure'
import { useClipboard } from '@athena/frontend/useClipboard'
import { useEffect, useMemo, useRef, useState } from 'react'
import { X, ArrowRight, Check, ChevronDown, ChevronRight, Copy, Download, ExternalLink, File, FileX, Folder, Package } from 'lucide-react'

import {
  acquireArtifactDownload,
  useArtifact,
  useArtifactExplorer,
  useArtifactLineage,
} from '@/api/hooks'
import CenteredLoader from '@/components/ui/CenteredLoader'
import StateView from '@/components/ui/StateView'
import DetailHeader from '@/components/ui/DetailHeader'
import DetailRow from '@/components/ui/DetailRow'
import { buildArtifactCallTree } from './artifactCallTree'
import type { ArtifactCallFolder } from './artifactCallTree'
import { useAgentAttachmentsOptional } from '@/context/AgentAttachmentContext'
import { useShiftKey } from '@/hooks/useShiftKey'
import type {
  Artifact,
  ArtifactLineage,
  ArtifactLineageNode,
  DeletedExecutionOutput,
  RunGraphProjection,
  RunAttemptProjection,
  RunRuntimeChildProjection,
} from '@/types'
import { cn } from '@/utils/cn'
import { getNodeStatusDotClass } from '@/constants/statusDots'
import type { Attachment } from '@/types/attachments'

interface ArtifactTreeProps {
  visible?: boolean
  runId: string
  attempts?: RunAttemptProjection[]
  runGraph?: RunGraphProjection | null
  runtimeChildProjections?: Record<string, RunRuntimeChildProjection>
  labId?: string
  onNavigateToRun?: (runId: string, artifactId?: string) => void
  artifactOpenRequest?: RunOpenRequest | null
}

type ExplorerSelection =
  | { kind: 'artifact'; artifactId: string; usageKey: string | null }
  | { kind: 'deleted_output'; output: DeletedExecutionOutput }

// Selection identifies a displayed usage; downloads and lineage retain artifact identity.
function artifactUsageKey(artifact: Artifact): string {
  return JSON.stringify([artifact.id, artifact.output_node_id, artifact.reuse?.kind ?? null])
}

function usageSelection(artifact: Artifact): ExplorerSelection {
  return { kind: 'artifact', artifactId: artifact.id, usageKey: artifactUsageKey(artifact) }
}

function artifactCanDownload(artifact: Artifact) {
  return artifact.data_access_kind === 'direct_url'
}

// Usage selection stays local; source navigation is a separate explicit action.
const artifactUsageStyles = {
  regular: {
    text: 'text-green-400', selectedText: 'text-green-300',
    selected: 'border-green-400 bg-green-500/10', lineage: 'border-green-500/50 bg-green-500/10',
  },
  cached: {
    text: 'text-purple-400', selectedText: 'text-purple-300',
    selected: 'border-purple-400 bg-purple-500/10', lineage: 'border-purple-500/50 bg-purple-500/10',
  },
  seeded: {
    text: 'text-blue-400', selectedText: 'text-blue-300',
    selected: 'border-blue-400 bg-blue-500/10', lineage: 'border-blue-500/50 bg-blue-500/10',
  },
}

function ArtifactSourceLink({ artifact, currentRunId, onNavigateToRun, compact = false }: {
  artifact: Artifact
  currentRunId: string
  onNavigateToRun?: (runId: string, artifactId?: string) => void
  compact?: boolean
}) {
  if (artifact.source_state === 'deleted') {
    return <span className="text-xs text-fg-muted">Source deleted</span>
  }
  if (artifact.source_state === 'none') return null
  const sourceRunId = artifact.run_id
  if (!sourceRunId || sourceRunId === currentRunId || !onNavigateToRun) return null
  const style = artifactUsageStyles[artifact.reuse?.kind ?? 'regular']
  return (
    <button
      type="button"
      className={cn(compact ? 'btn-ghost btn-icon btn-xs shrink-0' : 'inline-flex items-center gap-1 hover:brightness-125', style.text)}
      onClick={() => onNavigateToRun(sourceRunId, artifact.id)}
      aria-label={`View source for ${artifact.name}`}
      title="View source"
    >
      {!compact && 'View source '}
      <ExternalLink className={compact ? 'h-3.5 w-3.5' : 'h-3 w-3'} />
    </button>
  )
}

function CopyButton({ text, label }: { text: string; label: string }) {
  const { copied, failed, copy, label: copyLabel } = useClipboard(text, 1500)

  // Let the detail row's padding accommodate the button's vertical hit area.
  return (
    <button
      type="button"
      onClick={copy}
      className="btn-ghost btn-icon btn-xs -my-1.5 shrink-0"
      aria-label={copyLabel(`Copy ${label}`)}
      title={copyLabel(`Copy ${label}`)}
    >
      {copied ? (
        <Check className="h-3.5 w-3.5 text-success" />
      ) : failed ? (
        <X className="h-3.5 w-3.5 text-error" />
      ) : (
        <Copy className="h-3.5 w-3.5" />
      )}
    </button>
  )
}

function LineageArtifactButton({
  artifact,
  onSelect,
}: {
  artifact: ArtifactLineageNode
  onSelect: (artifactId: string) => void
}) {
  return (
    <button
      type="button"
      onClick={() => onSelect(artifact.id)}
      className="flex h-11 w-44 items-center gap-2 rounded-md border border-line bg-bg-secondary px-3 text-left transition-colors hover:border-green-500/50 hover:bg-bg-elevated"
      aria-label={`Select ${artifact.name}`}
      title={`Select ${artifact.name}`}
    >
      <File className="h-4 w-4 shrink-0 text-fg-muted" />
      <span className="min-w-0">
        <span className="block truncate text-xs text-fg">{artifact.name}</span>
        <span className="mt-0.5 block truncate font-mono text-[10px] text-fg-muted">
          {artifact.node_id ?? 'run output'}
        </span>
      </span>
    </button>
  )
}

function ArtifactLineageGraph({
  artifact,
  inputs,
  outputs,
  lineageAvailability,
  isLoading,
  error,
  onSelect,
  onRetry,
}: {
  artifact: Artifact
  inputs: ArtifactLineageNode[]
  outputs: ArtifactLineageNode[]
  lineageAvailability: ArtifactLineage['availability'] | undefined
  isLoading: boolean
  error: boolean
  onSelect: (artifactId: string) => void
  onRetry: () => void
}) {
  const usageStyle = artifactUsageStyles[artifact.reuse?.kind ?? 'regular']
  return (
    <section
      className="border-t border-line px-5 py-5"
      aria-label="Artifact lineage"
    >
      <h3 className="mb-3 font-medium uppercase tracking-wide text-fg-muted text-lg">
        Lineage
      </h3>

      {isLoading ? (
        <CenteredLoader className="min-h-14" label="Loading lineage" size="sm" />
      ) : error ? (
        <ReadFailure
          layout="inline"
          size="xs"
          className="py-3"
          message="Lineage is unavailable."
          onRetry={onRetry}
        />
      ) : (
        <div className="overflow-x-auto">
          {lineageAvailability === 'producer_history_deleted' && (
            <p className="mb-3 text-xs text-fg-muted">Producer history was deleted. Input lineage is unavailable.</p>
          )}
          {lineageAvailability === 'no_producer' && (
            <p className="mb-3 text-xs text-fg-muted">No producing attempt is recorded for this artifact.</p>
          )}
          <div className="flex min-w-max items-center gap-3 py-1">
            {inputs.length > 0 && (
              <>
                <div className="space-y-2">
                  {inputs.map((input) => (
                    <LineageArtifactButton
                      key={input.id}
                      artifact={input}
                      onSelect={onSelect}
                    />
                  ))}
                </div>
                <ArrowRight
                  className="h-4 w-4 shrink-0 text-fg-subtle"
                  aria-hidden="true"
                />
              </>
            )}

            <div className={cn('flex h-11 w-44 items-center gap-2 rounded-md border px-3', usageStyle.lineage)}>
              <File className={cn('h-4 w-4 shrink-0', usageStyle.text)} />
              <div className="min-w-0">
                <p className={cn('truncate text-xs font-medium', usageStyle.selectedText)}>
                  {artifact.name}
                </p>
                <p className="mt-0.5 truncate font-mono text-[10px] text-fg-muted">
                  {artifact.node_id ?? 'run output'}
                </p>
              </div>
            </div>

            {outputs.length > 0 && (
              <>
                <ArrowRight
                  className="h-4 w-4 shrink-0 text-fg-subtle"
                  aria-hidden="true"
                />
                <div className="space-y-2">
                  {outputs.map((output) => (
                    <LineageArtifactButton
                      key={output.id}
                      artifact={output}
                      onSelect={onSelect}
                    />
                  ))}
                </div>
              </>
            )}
          </div>
        </div>
      )}
    </section>
  )
}

export function ArtifactDetails({
  artifact,
  inputs,
  outputs,
  lineageAvailability,
  lineageLoading,
  lineageError,
  downloadError,
  onSelectArtifact,
  onRetryLineage,
  onNavigateToRun,
  currentRunId,
}: {
  artifact: Artifact
  inputs: ArtifactLineageNode[]
  outputs: ArtifactLineageNode[]
  lineageAvailability: ArtifactLineage['availability'] | undefined
  lineageLoading: boolean
  lineageError: boolean
  downloadError: string | null
  onSelectArtifact: (artifactId: string) => void
  onRetryLineage: () => void
  onNavigateToRun?: (runId: string, artifactId?: string) => void
  currentRunId: string
}) {
  const metadataEntries = Object.keys(artifact.metadata ?? {})
  const usageStyle = artifactUsageStyles[artifact.reuse?.kind ?? 'regular']

  return (
    <div className="min-h-0 flex-1 overflow-auto">
      <DetailHeader
        icon={<File aria-hidden="true" className={cn('h-5 w-5 shrink-0', usageStyle.text)} />}
        title={artifact.name}
      />

      {downloadError && (
        <div
          className="mx-5 mt-4 rounded-md border border-error/30 bg-error/10 px-3 py-2 text-xs text-error"
          role="alert"
        >
          {downloadError}
        </div>
      )}

      <section className="px-5 py-4" aria-label="Artifact details">
        <DetailRow label="Artifact ID">
          <div className="flex min-w-0 items-center gap-1">
            <code className="truncate font-mono text-[11px]">{artifact.id}</code>
            <CopyButton text={artifact.id} label="artifact ID" />
          </div>
        </DetailRow>
        <DetailRow label="Produced by">
          <div className="flex flex-wrap items-center gap-2">
            <span className="font-mono text-[11px]">
              {artifact.node_id ?? 'Run output'}
            </span>
            <ArtifactSourceLink artifact={artifact} currentRunId={currentRunId} onNavigateToRun={onNavigateToRun} />
          </div>
        </DetailRow>
        <DetailRow label="Created">
          {new Date(artifact.created_at).toLocaleString()}
        </DetailRow>
        <DetailRow label="Format">
          {artifact.format ?? 'Not declared'}
        </DetailRow>
        <DetailRow label="MIME type">
          {artifact.mime_type ?? 'Not declared'}
        </DetailRow>
        {artifact.size_bytes != null && (
          <DetailRow label="Size">{formatBytes(artifact.size_bytes, { decimals: 1 })}</DetailRow>
        )}
        {artifact.external_uri && (
          <DetailRow label="External URI">
            <div className="flex min-w-0 items-center gap-1">
              <code className="truncate font-mono text-[11px]">
                {artifact.external_uri}
              </code>
              <CopyButton text={artifact.external_uri} label="external URI" />
            </div>
          </DetailRow>
        )}
        {artifact.tags.length > 0 && (
          <DetailRow label="Tags">
            <div className="flex flex-wrap gap-1">
              {artifact.tags.map((tag) => (
                <span
                  key={tag}
                  className="rounded bg-bg-elevated px-1.5 py-0.5 text-[10px] text-fg-muted"
                >
                  {tag}
                </span>
              ))}
            </div>
          </DetailRow>
        )}
      </section>

      <ArtifactLineageGraph
        artifact={artifact}
        inputs={inputs}
        lineageAvailability={lineageAvailability}
        outputs={outputs}
        isLoading={lineageLoading}
        error={lineageError}
        onSelect={onSelectArtifact}
        onRetry={onRetryLineage}
      />

      {metadataEntries.length > 0 && (
        <section
          className="border-t border-line px-5 py-5"
          aria-label="Artifact metadata"
        >
          <h3 className="mb-3 font-medium uppercase tracking-wide text-fg-muted text-lg">
            Metadata
          </h3>
          <pre className="overflow-auto rounded-md border border-line bg-bg-secondary p-3 font-mono text-[11px] leading-relaxed text-fg-subtle">
            {JSON.stringify(artifact.metadata, null, 2)}
          </pre>
        </section>
      )}
    </div>
  )
}

function DeletedOutputDetails({ output }: { output: DeletedExecutionOutput }) {
  return (
    <div className="min-h-0 flex-1 overflow-auto">
      <header className="border-b border-line px-5 py-4">
        <div className="flex items-center gap-2">
          <FileX className="h-5 w-5 text-warning" />
          <h2 className="truncate font-medium text-warning text-xl">
            {output.name || output.output_name}
          </h2>
        </div>
        <p className="mt-1 text-xs text-fg-muted">Deleted execution output</p>
      </header>
      <section className="px-5 py-4">
        <DetailRow label="Status">
          <span className="text-warning">Deleted</span>
        </DetailRow>
        <DetailRow label="Deleted">
          {new Date(output.deleted_at).toLocaleString()}
        </DetailRow>
        <DetailRow label="Reason">
          {output.deleted_reason ?? 'Not recorded'}
        </DetailRow>
        <DetailRow label="Kind">{output.delivery_kind}</DetailRow>
        {output.size_bytes != null && (
          <DetailRow label="Size">{formatBytes(output.size_bytes, { decimals: 1 })}</DetailRow>
        )}
      </section>
    </div>
  )
}

export default function ArtifactTree({
  visible = true,
  runId,
  attempts,
  runGraph,
  runtimeChildProjections,
  labId,
  onNavigateToRun,
  artifactOpenRequest = null,
}: ArtifactTreeProps) {
  const {
    data: artifactPages,
    isLoading,
    isError,
    hasNextPage,
    fetchNextPage,
    isFetchingNextPage,
    refetch,
  } = useArtifactExplorer(runId, labId!)
  const hasArtifactSnapshot = artifactPages !== undefined
  const artifacts = useMemo(() => {
    const byId = new Map<string, Artifact>()
    artifactPages?.pages.forEach((page) => {
      page.artifacts.forEach((artifact) => byId.set(artifactUsageKey(artifact), artifact))
    })
    return Array.from(byId.values())
  }, [artifactPages])
  const attachmentsContext = useAgentAttachmentsOptional()
  const canAttach = attachmentsContext?.canAttach ?? false
  const shiftPressed = useShiftKey()
  const [expandedFolders, setExpandedFolders] = useState<Set<string>>(new Set())
  const handledOpenVersion = useRef<number | null>(null)
  const [selection, setSelection] = useState<ExplorerSelection | null>(null)
  const [downloadingArtifactId, setDownloadingArtifactId] = useState<
    string | null
  >(null)
  const focusedArtifactId = selection?.kind === 'artifact' && selection.usageKey === null
    ? selection.artifactId : null
  const pendingOpen = artifactOpenRequest?.runId === runId
    && artifactOpenRequest.version !== handledOpenVersion.current
    ? artifactOpenRequest : null
  const [downloadError, setDownloadError] = useState<string | null>(null)
  const seenFolders = useRef(new Set<string>())
  const listedUsageKeys = useRef(new Set<string>())

  const attemptByNode = useMemo(() => {
    const map = new Map<string, RunAttemptProjection['resolution']>()
    attempts?.forEach((attempt) => {
      map.set(attempt.node_id, attempt.resolution)
    })
    return map
  }, [attempts])

  const usageMap = useMemo(
    () => new Map(artifacts.map((artifact) => [artifactUsageKey(artifact), artifact])),
    [artifacts],
  )


  const { roots: producerRoots, folders: producerGroups } = useMemo(
    () => buildArtifactCallTree(
      artifacts,
      attempts,
      runGraph,
      runtimeChildProjections,
      runId,
    ),
    [artifacts, attempts, runGraph, runtimeChildProjections, runId],
  )

  const visibleArtifacts = useMemo(
    () => producerGroups.flatMap((group) => group.artifacts),
    [producerGroups],
  )

  useEffect(() => {
    if (focusedArtifactId && !visibleArtifacts.some((artifact) => artifact.id === focusedArtifactId)
      && hasNextPage && !isFetchingNextPage && !isError) {
      void fetchNextPage()
    }
  }, [focusedArtifactId, visibleArtifacts, hasNextPage, isFetchingNextPage, isError, fetchNextPage])

  useEffect(() => {
    if (!visible) setDownloadError(null)
  }, [visible])

  useEffect(() => {
    setSelection(null)
    setExpandedFolders(new Set())
    setDownloadError(null)
    seenFolders.current.clear()
    listedUsageKeys.current.clear()
  }, [runId])

  useEffect(() => {
    if (!pendingOpen) return
    handledOpenVersion.current = pendingOpen.version
    if (pendingOpen.artifactId) {
      setSelection({ kind: 'artifact', artifactId: pendingOpen.artifactId, usageKey: null })
      setDownloadError(null)
    }
  }, [pendingOpen])

  useEffect(() => {
    const newFolderIds = producerGroups
      .filter((group) => !group.attempt || group.attempt.status === 'succeeded' || group.attempt.status === 'running')
      .map((group) => group.id)
      .filter((folderId) => !seenFolders.current.has(folderId))
    if (!newFolderIds.length) return
    newFolderIds.forEach((folderId) => seenFolders.current.add(folderId))
    setExpandedFolders((current) => new Set([...current, ...newFolderIds]))
  }, [producerGroups])

  useEffect(() => {
    if (!focusedArtifactId) return
    const expand = new Set<string>()
    const visit = (folder: ArtifactCallFolder): boolean => {
      const children = folder.children.map(visit)
      const contains = folder.artifacts.some((artifact) => artifact.id === focusedArtifactId)
        || children.some(Boolean)
      if (contains) expand.add(folder.id)
      return contains
    }
    producerRoots.forEach(visit)
    setExpandedFolders((current) => new Set([...current, ...expand]))
  }, [focusedArtifactId, producerRoots])

  useEffect(() => {
    if (!hasArtifactSnapshot || isError) return

    const previousIds = listedUsageKeys.current
    const currentIds = new Set(usageMap.keys())
    listedUsageKeys.current = currentIds

    if (
      focusedArtifactId
      || selection?.kind !== 'artifact'
      || selection.usageKey === null
      || !previousIds.has(selection.usageKey)
      || currentIds.has(selection.usageKey)
    ) return

    const firstArtifact = producerGroups.flatMap((group) => group.artifacts)[0]
    if (firstArtifact) {
      setSelection(usageSelection(firstArtifact))
      return
    }
    const firstDeletedOutput = producerGroups.flatMap(
      (group) => group.deletedOutputs,
    )[0]
    setSelection(
      firstDeletedOutput
        ? { kind: 'deleted_output', output: firstDeletedOutput }
        : null,
    )
  }, [
    usageMap,
    focusedArtifactId,
    hasArtifactSnapshot,
    isError,
    producerGroups,
    selection,
  ])

  useEffect(() => {
    if (selection || pendingOpen) return
    const firstArtifact = producerGroups.flatMap((group) => group.artifacts)[0]
    if (firstArtifact) {
      setSelection(usageSelection(firstArtifact))
      return
    }
    const firstDeletedOutput = producerGroups.flatMap(
      (group) => group.deletedOutputs,
    )[0]
    if (firstDeletedOutput)
      setSelection({ kind: 'deleted_output', output: firstDeletedOutput })
  }, [pendingOpen, producerGroups, selection])

  const selectedArtifactId =
    selection?.kind === 'artifact' ? selection.artifactId : ''
  const listedSelectedArtifact = selection?.kind === 'artifact' && selection.usageKey !== null
    ? usageMap.get(selection.usageKey)
    : visibleArtifacts.find((artifact) => artifact.id === selectedArtifactId
      && artifact.run_id === runId && artifact.reuse === null)
      ?? visibleArtifacts.find((artifact) => artifact.id === selectedArtifactId)
      ?? artifacts.find((artifact) => artifact.id === selectedArtifactId)
  const selectedArtifactQuery = useArtifact(listedSelectedArtifact ? '' : selectedArtifactId)
  const {
    data: fetchedSelectedArtifact,
    isLoading: selectedArtifactLoading,
    isError: selectedArtifactError,
  } = selectedArtifactQuery
  const selectedArtifact = listedSelectedArtifact ?? fetchedSelectedArtifact
  const {
    data: lineage,
    isLoading: lineageLoading,
    isError: lineageError,
    refetch: refetchLineage,
  } = useArtifactLineage(selectedArtifactId)
  const hasLineageSnapshot = lineage !== undefined

  const selectArtifact = (artifactId: string) => {
    setSelection({ kind: 'artifact', artifactId, usageKey: null })
    setDownloadError(null)
  }

  const toggleFolder = (folderId: string) => {
    setExpandedFolders((current) => {
      const next = new Set(current)
      if (next.has(folderId)) next.delete(folderId)
      else next.add(folderId)
      return next
    })
  }

  const downloadArtifact = async (artifact: Artifact) => {
    if (!artifactCanDownload(artifact) || downloadingArtifactId) return
    setDownloadingArtifactId(artifact.id)
    setDownloadError(null)
    try {
      const descriptor = await acquireArtifactDownload(artifact.id)
      const accessUrl = new URL(descriptor.access_url)
      if (!['http:', 'https:'].includes(accessUrl.protocol)) {
        throw new Error('Artifact access returned an unsupported URL')
      }
      const anchor = document.createElement('a')
      anchor.href = accessUrl.toString()
      anchor.download = artifact.name
      anchor.rel = 'noopener'
      document.body.appendChild(anchor)
      anchor.click()
      anchor.remove()
    } catch {
      setDownloadError(
        'Artifact download could not be started. Please try again.',
      )
    } finally {
      setDownloadingArtifactId(null)
    }
  }

  if (isLoading && !hasArtifactSnapshot) {
    return (
      <CenteredLoader className="h-full min-h-32" label="Loading artifacts" />
    )
  }

  if (isError && !hasArtifactSnapshot) {
    return (
      <StateView scope="pane"
        icon={Package}
        title="Could not load artifacts"
        description="Retry to view this run’s outputs."
        onRetry={() => refetch()}
      />
    )
  }

  if (!producerGroups.length && !selectedArtifactId && !hasNextPage) {
    return (
      <StateView kind="empty" scope="pane"
        icon={Package}
        title="No artifacts yet"
        description="Artifacts will appear here as the run produces outputs"
      />
    )
  }

  const renderFolder = (group: ArtifactCallFolder, depth: number): React.ReactNode => {
    const expanded = expandedFolders.has(group.id)
    const attempt = attemptByNode.get(group.nodeId)
    const isCached = !group.attempt && attempt === 'cached'
    const itemCount = group.loadedItemCount
    return (
      <div key={group.id}>
        <div
          className={cn(
            'group flex h-12 items-center gap-1 border-l-2 pr-1 text-sm transition-colors hover:bg-bg-elevated',
            isCached
              ? 'border-purple-400/40'
              : 'border-transparent',
          )}
          style={{ paddingLeft: 8 + depth * 16 }}
        >
          <button
            type="button"
            className="flex h-full min-w-0 flex-1 items-center gap-2 text-left"
            onClick={() => toggleFolder(group.id)}
            title={group.nodeId === '_root' ? undefined : group.nodeId}
            aria-expanded={expanded}
            aria-label={
              isCached
                ? `${group.label}, cached artifacts`
                : undefined
            }
          >
            {expanded ? (
              <ChevronDown className="h-4 w-4 text-fg-muted" />
            ) : (
              <ChevronRight className="h-4 w-4 text-fg-muted" />
            )}
            <Folder
              className={cn(
                'h-4 w-4 shrink-0',
                isCached ? 'text-purple-400' : 'text-green-400',
              )}
            />
            <span className="min-w-0 flex-1">
              <span className="block truncate text-xs text-fg">
                {group.label}
                {group.attempt && (
                  <span className="ml-2 inline-flex items-center gap-1 text-fg-muted">
                    <span className={cn('h-1.5 w-1.5 rounded-full', getNodeStatusDotClass(group.attempt.status))} />
                    <span className="capitalize">{group.attempt.status.replace(/_/g, ' ')}</span>
                  </span>
                )}
              </span>
              <span className="mt-0.5 block text-[10px] text-fg-subtle">
                {itemCount} {hasNextPage ? 'loaded' : itemCount === 1 ? 'item' : 'items'}
              </span>
            </span>
          </button>
        </div>

        {expanded && (
          <div>
            {group.children.map((child) => renderFolder(child, depth + 1))}
            {group.artifacts.map((artifact) => {
              const selected = selection?.kind === 'artifact'
                && (selection.usageKey === artifactUsageKey(artifact)
                  || (selection.usageKey === null && artifact === listedSelectedArtifact))
              const artifactAttachment: Attachment | null = artifact.content_hash
                ? {
                    type: 'artifact',
                    artifactId: artifact.id,
                    artifactName: artifact.name,
                    contentHash: artifact.content_hash,
                    sizeBytes: artifact.size_bytes,
                    nodeId: artifact.node_id,
                    runId: artifact.run_id,
                  }
                : null
              const attached = artifactAttachment
                ? attachmentsContext?.isAttached(artifactAttachment) ?? false
                : false
              const attachableArtifact = canAttach && artifactAttachment !== null
              const canDownload = artifactCanDownload(artifact)
              const downloadPending =
                downloadingArtifactId === artifact.id
              const artifactReuse = artifact.reuse
              const artifactIsCached = artifactReuse?.kind === 'cached'
              const artifactIsSeeded = artifactReuse?.kind === 'seeded'
              const usageStyle = artifactUsageStyles[artifactReuse?.kind ?? 'regular']

              const select = (event: React.MouseEvent) => {
                if (
                  event.shiftKey &&
                  attachmentsContext &&
                  attachableArtifact
                ) {
                  event.preventDefault()
                  if (!artifactAttachment) return
                  if (attached) {
                    attachmentsContext.removeAttachment(artifactAttachment)
                  } else {
                    attachmentsContext.addAttachment(artifactAttachment)
                  }
                  return
                }
                setSelection(usageSelection(artifact))
                setDownloadError(null)
              }

              return (
                <div
                  key={artifactUsageKey(artifact)}
                  className={cn(
                    'group/file flex h-12 items-center gap-1 border-l-2 pr-1 text-sm transition-colors',
                    selected
                      ? usageStyle.selected
                      : attached
                        ? 'border-athena-500/50 bg-athena-500/5'
                        : artifactIsCached
                          ? 'border-purple-400/25 hover:bg-purple-500/10'
                          : artifactIsSeeded
                            ? 'border-blue-400/25 hover:bg-blue-500/10'
                            : 'border-transparent hover:bg-bg-elevated',
                    shiftPressed &&
                      attachableArtifact &&
                      'hover:shadow-glow-sm',
                  )}
                  style={{ paddingLeft: 28 + depth * 16 }}
                >
                  <button
                    type="button"
                    className="flex h-full min-w-0 flex-1 items-center gap-2 text-left"
                    onClick={select}
                    aria-pressed={selected}
                    title={
                      attachableArtifact
                        ? 'Shift+click to attach/detach from agent'
                        : undefined
                    }
                  >
                    <File
                      className={cn(
                        'h-4 w-4 shrink-0',
                        selected || attached
                          ? usageStyle.text
                          : artifactIsCached
                            ? 'text-purple-400'
                            : artifactIsSeeded
                              ? 'text-blue-400'
                              : 'text-fg-muted',
                      )}
                    />
                    <div className="min-w-0 flex-1">
                      <p
                        className={cn(
                          'truncate text-xs',
                          selected ? usageStyle.selectedText : 'text-fg',
                        )}
                      >
                        {artifact.name}
                      </p>
                      <p className="mt-0.5 truncate text-[10px] text-fg-subtle">
                        {artifact.mime_type ??
                          artifact.format ??
                          'unknown type'}
                        {artifact.size_bytes != null
                          ? ` · ${formatBytes(artifact.size_bytes, { decimals: 1 })}`
                          : ''}
                      </p>
                    </div>
                  </button>
                  <ArtifactSourceLink artifact={artifact} currentRunId={runId} onNavigateToRun={onNavigateToRun} compact />
                  <button
                    type="button"
                    className="btn-ghost btn-icon btn-xs shrink-0"
                    onClick={(event) => {
                      event.stopPropagation()
                      void downloadArtifact(artifact)
                    }}
                    disabled={!canDownload || downloadPending}
                    aria-label={`Download ${artifact.name}`}
                    title={
                      canDownload
                        ? `Download ${artifact.name}`
                        : `Download unavailable: ${artifact.data_access_reason}`
                    }
                    aria-busy={downloadPending}
                  >
                    {downloadPending ? (
                      <LoadingSpinner label="Downloading artifact" decorative />
                    ) : (
                      <Download className="h-3.5 w-3.5" />
                    )}
                  </button>
                </div>
              )
            })}

            {group.deletedOutputs.map((output) => {
              const selected =
                selection?.kind === 'deleted_output' &&
                selection.output.id === output.id
              return (
                <button
                  type="button"
                  key={output.id}
                  className={cn(
                    'flex h-12 w-full items-center gap-2 border-l-2 pr-2 text-left text-sm transition-colors',
                    selected
                      ? 'border-warning bg-warning/10'
                      : 'border-transparent hover:bg-warning/5',
                  )}
                  style={{ paddingLeft: 32 + depth * 16 }}
                  onClick={() =>
                    setSelection({ kind: 'deleted_output', output })
                  }
                >
                  <FileX className="h-4 w-4 shrink-0 text-warning" />
                  <span className="min-w-0 flex-1">
                    <span className="block truncate text-xs text-warning">
                      {output.name || output.output_name}
                    </span>
                    <span className="mt-0.5 block text-[10px] text-warning">
                      deleted
                    </span>
                  </span>
                </button>
              )
            })}
          </div>
        )}
      </div>
    )
  }

  return (
    <div className="flex h-full min-h-[30rem] overflow-hidden bg-bg">
      <aside
        className="flex min-h-0 w-[38%] min-w-[17rem] max-w-[28rem] flex-col border-r border-line bg-bg-secondary/30"
        aria-label="Artifact files"
      >
        <div className="min-h-0 flex-1 overflow-auto">
          {producerRoots.map((group) => renderFolder(group, 0))}
        </div>

        {hasNextPage && (
          <div className="border-t border-line p-2">
            <button
              type="button"
              className="btn-ghost btn-sm w-full"
              onClick={() => void fetchNextPage()}
              disabled={isFetchingNextPage}
              aria-busy={isFetchingNextPage}
            >
              {isFetchingNextPage && (
                <LoadingSpinner label="Loading more artifacts" decorative />
              )}
              Load more artifacts
            </button>
          </div>
        )}
      </aside>

      <main
        className="flex min-h-0 min-w-0 flex-1 flex-col overflow-hidden bg-bg"
        aria-label="Selected artifact"
      >
        {selection?.kind === 'deleted_output' ? (
          <DeletedOutputDetails output={selection.output} />
        ) : selectedArtifact ? (
          <ArtifactDetails
            artifact={selectedArtifact}
            inputs={lineage?.inputs ?? []}
            lineageAvailability={lineage?.availability}
            outputs={lineage?.outputs ?? []}
            lineageLoading={lineageLoading && !hasLineageSnapshot}
            lineageError={lineageError && !hasLineageSnapshot}
            downloadError={downloadError}
            onSelectArtifact={selectArtifact}
            onRetryLineage={() => refetchLineage()}
            onNavigateToRun={onNavigateToRun}
            currentRunId={runId}
          />
        ) : selectedArtifactLoading ? (
          <CenteredLoader className="h-full" label="Loading artifact" />
        ) : selectedArtifactId && selectedArtifactError ? (
          <StateView scope="pane"
            icon={Package}
            title="Could not load artifact"
            description="Retry to view this artifact’s details."
            onRetry={() => selectedArtifactQuery.refetch()}
          />
        ) : (
          <div className="flex h-full items-center justify-center text-sm text-fg-muted">
            Select an artifact to inspect it.
          </div>
        )}
      </main>
    </div>
  )
}
