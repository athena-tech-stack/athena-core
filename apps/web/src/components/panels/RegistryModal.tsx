import { useEffect, useLayoutEffect, useMemo, useRef, useState } from 'react'
import { Code2, FileCode, Eye, Workflow } from 'lucide-react'
import { useDiscoveryOptional, type DiscoveryView } from '@/context/DiscoveryContext'
import CenteredLoader from '@/components/ui/CenteredLoader'
import StandardDialog from '@/components/ui/StandardDialog'
import CompactSearchField from '@/components/ui/CompactSearchField'
import type {
  DiscoverySource,
  SurfaceDiscoveredBlock,
  SurfaceDiscoveredWorkflow,
} from '@athena/contracts/generated/shared-contracts'
import type { RegistryInspector, RegistryTab } from '@/types'

type TabType = RegistryTab

interface RegistryModalProps {
  open?: boolean
  onClose: () => void
  initialTab?: TabType
  onExited?: () => void
  discoveryOverride?: DiscoveryView | null
}

function ExpandableDescription({ description }: { description: string | null | undefined }) {
  const [expanded, setExpanded] = useState(false)
  const [canToggle, setCanToggle] = useState(false)
  const descriptionRef = useRef<HTMLParagraphElement>(null)

  useEffect(() => {
    setExpanded(false)
  }, [description])

  useLayoutEffect(() => {
    if (!description || expanded) return

    const element = descriptionRef.current
    if (!element) return

    const measure = () => {
      const hasLayoutMetrics = element.scrollHeight > 0 && element.clientHeight > 0
      const likelyOverflowing = hasLayoutMetrics
        ? element.scrollHeight > element.clientHeight + 1
        : description.length > 140
      setCanToggle(likelyOverflowing)
    }

    measure()

    if (typeof ResizeObserver === 'undefined') {
      window.addEventListener('resize', measure)
      return () => window.removeEventListener('resize', measure)
    }

    const observer = new ResizeObserver(measure)
    observer.observe(element)
    return () => observer.disconnect()
  }, [description, expanded])

  if (!description) return null

  return (
    <div className="mt-0.5">
      <p
        ref={descriptionRef}
        className={`text-xs leading-relaxed text-fg-subtle ${expanded ? '' : 'line-clamp-2'}`}
      >
        {description}
      </p>
      {canToggle && (
        <button
          type="button"
          onClick={() => setExpanded((current) => !current)}
          aria-expanded={expanded}
          className="mt-1 text-xs text-athena-400 transition-colors hover:text-athena-300"
        >
          {expanded ? 'Show less' : 'Show more'}
        </button>
      )}
    </div>
  )
}

function shortCommit(commitSha: string | null | undefined): string | null {
  const normalized = commitSha?.trim()
  return normalized ? normalized.slice(0, 7) : null
}

function sourceBadgeClass(tone: DiscoverySource['availability_tone']): string {
  switch (tone) {
    case 'active':
      return 'bg-success/15 text-success'
    case 'attention':
      return 'bg-warning/15 text-warning'
    case 'waiting':
      return 'border border-line/70 bg-bg-tertiary text-fg-muted'
    case 'error':
      return 'bg-error/10 text-error'
    case 'muted':
    default:
      return 'bg-bg-tertiary text-fg-muted'
  }
}

function SourceBadge({ source }: { source: DiscoverySource | null | undefined }) {
  if (!source) return null

  const availabilityLabel = source.availability_label
  const commit = shortCommit(source.commit_sha)
  const label = commit ?? availabilityLabel
  const title = source.commit_sha
    ? `${availabilityLabel} at ${source.commit_sha}`
    : availabilityLabel

  return (
    <span
      className={`text-[10px] px-2 py-0.5 rounded font-mono ${sourceBadgeClass(source.availability_tone)}`}
      title={title}
    >
      {label}
    </span>
  )
}

function InterfaceSummary({
  inputs,
  outputs,
  nodeCount,
}: {
  inputs: string[]
  outputs: string[]
  nodeCount?: number
}) {
  if (inputs.length === 0 && outputs.length === 0 && nodeCount === undefined) return null

  return (
    <div className="mt-1 flex flex-wrap gap-x-4 gap-y-1 text-xs text-fg-muted">
      {inputs.length > 0 && (
        <span>
          <span className="text-fg-subtle">Inputs:</span> {inputs.join(', ')}
        </span>
      )}
      {outputs.length > 0 && (
        <span>
          <span className="text-fg-subtle">Outputs:</span> {outputs.join(', ')}
        </span>
      )}
      {nodeCount !== undefined && (
        <span>
          <span className="text-fg-subtle">Nodes:</span> {nodeCount}
        </span>
      )}
    </div>
  )
}

function WorkflowItem({
  workflow,
  source,
}: {
  workflow: SurfaceDiscoveredWorkflow
  source?: DiscoverySource | null
}) {
  const inputs = workflow.graph.interface_inputs ?? []
  const outputs = workflow.graph.interface_outputs ?? []
  const nodeCount = workflow.graph.nodes?.length ?? 0
  const sourceLabel = source?.repo_url ?? source?.workspace_name ?? null

  return (
    <div className="p-2 rounded-lg hover:bg-bg-tertiary transition-colors">
      <div className="flex items-start gap-2.5">
        <div className="w-8 h-8 rounded-md bg-athena-500/10 flex items-center justify-center flex-shrink-0">
          <Workflow className="w-4 h-4 text-athena-500" />
        </div>
        <div className="flex-1 min-w-0">
          <div className="flex items-center gap-2">
            <span className="text-sm font-medium text-fg">{workflow.name}</span>
            <SourceBadge source={source} />
            {sourceLabel && (
              <span className="text-[10px] px-2 py-0.5 rounded bg-bg-tertiary text-fg-muted">
                {sourceLabel}
              </span>
            )}
          </div>
          <div className="text-xs text-fg-muted font-mono truncate">{workflow.file_path}</div>
          <ExpandableDescription description={workflow.description} />
          <InterfaceSummary
            inputs={inputs.map((input) => input.name)}
            outputs={outputs}
            nodeCount={nodeCount}
          />
        </div>
      </div>
    </div>
  )
}

function BlockItem({ block, source }: { block: SurfaceDiscoveredBlock; source?: DiscoverySource | null }) {
  const inputs = block.inputs ?? []
  const outputs = block.outputs ?? []
  const sourceLabel = source?.repo_url ?? source?.workspace_name ?? null

  return (
    <div className="p-2 rounded-lg hover:bg-bg-tertiary transition-colors">
      <div className="flex items-start gap-2.5">
        <div className="w-8 h-8 rounded-md bg-emerald-500/10 flex items-center justify-center flex-shrink-0">
          <FileCode className="w-4 h-4 text-emerald-400" />
        </div>
        <div className="flex-1 min-w-0">
          <div className="flex items-center gap-2">
            <span className="text-sm font-medium text-fg">{block.name}</span>
            <SourceBadge source={source} />
            {sourceLabel && (
              <span className="text-[10px] px-2 py-0.5 rounded bg-bg-tertiary text-fg-muted">
                {sourceLabel}
              </span>
            )}
          </div>
          <div className="text-xs text-fg-muted font-mono truncate">{block.file_path}</div>
          <ExpandableDescription description={block.description} />
          <InterfaceSummary
            inputs={inputs.map((input) => input.name)}
            outputs={outputs}
          />
        </div>
      </div>
    </div>
  )
}

function InspectorItem({ inspector, source }: { inspector: RegistryInspector; source?: DiscoverySource | null }) {
  const sourceLabel = source?.repo_url ?? source?.workspace_name ?? null

  return (
    <div className="p-2 rounded-lg hover:bg-bg-tertiary transition-colors">
      <div className="flex items-start gap-2.5">
        <div className="w-8 h-8 rounded-md bg-purple-500/10 flex items-center justify-center flex-shrink-0">
          <Eye className="w-4 h-4 text-purple-400" />
        </div>
        <div className="flex-1 min-w-0">
          <div className="flex items-center gap-2">
            <span className="text-sm font-medium text-fg">{inspector.name}</span>
            {inspector.buildStatus === 'failed' ? (
              <span className="rounded bg-error/10 px-2 py-0.5 text-[10px] font-medium text-error">
                Build failed
              </span>
            ) : null}
            <SourceBadge source={source} />
            {sourceLabel && (
              <span className="text-[10px] px-2 py-0.5 rounded bg-bg-tertiary text-fg-muted">
                {sourceLabel}
              </span>
            )}
          </div>
          {inspector.sources.length > 0 && (
            <div className="text-xs text-fg-muted font-mono truncate">
              {inspector.sources.join(', ')}
            </div>
          )}
          <ExpandableDescription description={inspector.description} />
          {inspector.buildStatus === 'failed' && inspector.buildError ? (
            <p className="mt-1 text-xs text-error">{inspector.buildError}</p>
          ) : null}
        </div>
      </div>
    </div>
  )
}

export default function RegistryModal({
  open = true,
  onClose,
  initialTab,
  onExited,
  discoveryOverride = null,
}: RegistryModalProps) {
  const resolveInitialTab = (tab: TabType | undefined): TabType => (
    tab === 'workflows' || tab === 'blocks' || tab === 'inspectors' ? tab : 'blocks'
  )
  const [activeTab, setActiveTab] = useState<TabType>(resolveInitialTab(initialTab))
  const [search, setSearch] = useState('')
  const liveDiscovery = useDiscoveryOptional()
  const discovery = discoveryOverride ?? liveDiscovery

  useEffect(() => {
    if (!open) return
    setActiveTab(resolveInitialTab(initialTab))
    setSearch('')
  }, [initialTab, open])

  // Memoize arrays to prevent useMemo dependency warnings
  const workflows = useMemo(() => discovery?.workflows ?? [], [discovery?.workflows])
  const blocks = useMemo(() => discovery?.blocks ?? [], [discovery?.blocks])
  const inspectors = useMemo(() => discovery?.inspectors ?? [], [discovery?.inspectors])
  const sourcesById = useMemo(
    () => new Map((discovery?.sources ?? []).map((source) => [source.source_id, source] as const)),
    [discovery?.sources],
  )
  const isLoading = discovery?.isLoading ?? true

  const filteredWorkflows = useMemo(() => {
    if (!search.trim()) return workflows
    const lower = search.toLowerCase()
    return workflows.filter(
      (workflow) => {
        const source = sourcesById.get(workflow.source_id)
        return (
          (workflow.name ?? '').toLowerCase().includes(lower) ||
          workflow.file_path.toLowerCase().includes(lower) ||
          workflow.workflow_key.toLowerCase().includes(lower) ||
          workflow.description?.toLowerCase().includes(lower) ||
          (source?.repo_url ?? '').toLowerCase().includes(lower) ||
          (source?.workspace_name ?? '').toLowerCase().includes(lower) ||
          (source?.commit_sha ?? '').toLowerCase().includes(lower)
        )
      }
    )
  }, [search, sourcesById, workflows])

  const filteredBlocks = useMemo(() => {
    if (!search.trim()) return blocks
    const lower = search.toLowerCase()
    return blocks.filter(
      (block) => {
        const source = sourcesById.get(block.source_id)
        return (
          (block.name ?? '').toLowerCase().includes(lower) ||
          block.file_path.toLowerCase().includes(lower) ||
          block.description?.toLowerCase().includes(lower) ||
          (source?.repo_url ?? '').toLowerCase().includes(lower) ||
          (source?.workspace_name ?? '').toLowerCase().includes(lower) ||
          (source?.commit_sha ?? '').toLowerCase().includes(lower)
        )
      }
    )
  }, [search, blocks, sourcesById])

  const filteredInspectors = useMemo(() => {
    if (!search.trim()) return inspectors
    const lower = search.toLowerCase()
    return inspectors.filter(
      (inspector) => {
        const source = sourcesById.get(inspector.source_id ?? '')
        return (
          (inspector.name ?? '').toLowerCase().includes(lower) ||
          inspector.description?.toLowerCase().includes(lower) ||
          inspector.buildError?.toLowerCase().includes(lower) ||
          inspector.sources.some((s) => s.toLowerCase().includes(lower)) ||
          (source?.repo_url ?? '').toLowerCase().includes(lower) ||
          (source?.workspace_name ?? '').toLowerCase().includes(lower) ||
          (source?.commit_sha ?? '').toLowerCase().includes(lower)
        )
      }
    )
  }, [search, inspectors, sourcesById])

  const tabColors: Record<TabType, {
    border: string
    searchTone: 'athena' | 'emerald' | 'purple'
  }> = {
    workflows: { border: 'border-athena-500', searchTone: 'athena' },
    blocks: { border: 'border-emerald-400', searchTone: 'emerald' },
    inspectors: { border: 'border-purple-400', searchTone: 'purple' },
  }

  const tabs: { id: TabType; label: string; count: number }[] = [
    { id: 'workflows', label: 'Workflows', count: workflows.length },
    { id: 'blocks', label: 'Blocks', count: blocks.length },
    { id: 'inspectors', label: 'Inspectors', count: inspectors.length },
  ]

  return (
    <StandardDialog
      open={open}
      title="Lab Registry"
      description="Browse discovered workflows, blocks, and inspectors for the current selected surface."
      icon={<Code2 className="h-4 w-4" />}
      size="xl"
      onClose={onClose}
      onExited={onExited}
      contentClassName="h-[56vh] min-h-[24rem]"
      headerClassName="px-5 py-4 [&_[aria-hidden=true]]:h-7 [&_[aria-hidden=true]]:w-7 [&_p]:mt-1 [&_p]:truncate [&_p]:whitespace-nowrap"
      bodyClassName="flex min-h-0 flex-1 flex-col p-0 overflow-hidden"
      footerClassName="justify-start bg-bg/70 px-5 py-3"
      footer={(
        <p className="text-xs text-fg-muted">
          {activeTab === 'workflows' && 'Workflows are discovered from @workflow decorators in Python files'}
          {activeTab === 'blocks' && 'Blocks are discovered from @block decorators in Python files'}
          {activeTab === 'inspectors' && 'Inspectors are discovered from manifest.json files in the configured inspectors path'}
        </p>
      )}
    >
      <>
        {/* Tabs */}
        <div className="flex border-b border-line px-5">
          {tabs.map((tab) => (
            <button
              key={tab.id}
              onClick={() => setActiveTab(tab.id)}
              className={`px-4 py-2.5 text-sm font-medium transition-colors border-b-2 -mb-px ${
                activeTab === tab.id
                  ? `${tabColors[tab.id].border} text-fg`
                  : 'border-transparent text-fg-muted hover:text-fg'
              }`}
            >
              {tab.label}
              {tab.count > 0 && (
                <span className="ml-2 text-xs text-fg-subtle">{tab.count}</span>
              )}
            </button>
          ))}
        </div>

        {/* Search */}
        <div className="border-b border-line px-5 py-3">
          <CompactSearchField
            value={search}
            onChange={setSearch}
            placeholder={`Search ${activeTab}...`}
            autoFocus
            tone={tabColors[activeTab].searchTone}
          />
        </div>

        {/* Content */}
        <div
          key={activeTab}
          data-testid="registry-results"
          className="min-h-0 flex-1 overflow-auto p-2"
        >
          {isLoading ? (
            <CenteredLoader className="min-h-40" label="Loading registry" />
          ) : activeTab === 'workflows' ? (
            filteredWorkflows.length === 0 ? (
              <div className="grid min-h-full place-items-center text-center text-fg-muted">
                <div>
                  {workflows.length === 0 ? (
                    <>
                      <Workflow className="w-8 h-8 mx-auto mb-2 text-athena-500/50" />
                      <p>No workflows discovered in active repos for this context</p>
                      <p className="text-xs mt-1">
                        Use the <code className="text-athena-400">@workflow</code> decorator to create workflows
                      </p>
                    </>
                  ) : (
                    <p>No workflows found matching "{search}"</p>
                  )}
                </div>
              </div>
            ) : (
              <div className="space-y-1">
                {filteredWorkflows.map((workflow) => (
                  <WorkflowItem
                    key={`${workflow.source_id}:${workflow.workflow_key}`}
                    workflow={workflow}
                    source={sourcesById.get(workflow.source_id)}
                  />
                ))}
              </div>
            )
          ) : activeTab === 'blocks' ? (
            filteredBlocks.length === 0 ? (
              <div className="grid min-h-full place-items-center text-center text-fg-muted">
                <div>
                  {blocks.length === 0 ? (
                    <>
                      <Code2 className="w-8 h-8 mx-auto mb-2 text-fg-subtle" />
                      <p>No blocks discovered in active repos for this context</p>
                      <p className="text-xs mt-1">
                        Use the <code className="text-athena-400">@block</code> decorator to create blocks
                      </p>
                    </>
                  ) : (
                    <p>No blocks found matching "{search}"</p>
                  )}
                </div>
              </div>
            ) : (
              <div className="space-y-1">
                {filteredBlocks.map((block) => (
                  <BlockItem
                    key={`${block.file_path}:${block.entrypoint}`}
                    block={block}
                    source={sourcesById.get(block.source_id)}
                  />
                ))}
              </div>
            )
          ) : (
            filteredInspectors.length === 0 ? (
              <div className="grid min-h-full place-items-center text-center text-fg-muted">
                <div>
                  {inspectors.length === 0 ? (
                    <>
                      <Eye className="w-8 h-8 mx-auto mb-2 text-purple-400/50" />
                      <p>No inspectors found in active repos for this context</p>
                      <p className="text-xs mt-1">
                        Add web inspector packages under the configured inspectors path.
                      </p>
                    </>
                  ) : (
                    <p>No inspectors found matching "{search}"</p>
                  )}
                </div>
              </div>
            ) : (
              <div className="space-y-1">
                {filteredInspectors.map((inspector, idx) => (
                  <InspectorItem
                    key={inspector.name ?? idx}
                    inspector={inspector}
                    source={sourcesById.get(inspector.source_id ?? '')}
                  />
                ))}
              </div>
            )
          )}
        </div>
      </>
    </StandardDialog>
  )
}
