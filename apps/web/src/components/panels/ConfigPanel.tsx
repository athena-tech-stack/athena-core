import { useSurfaceActive } from '@/context/SurfaceActivityContext'
import { useState, useCallback, useMemo, useEffect } from 'react'
import { createPortal } from 'react-dom'
import { X, Settings, AlertCircle, GitBranch, Database, GitFork, SkipForward, ExternalLink, Maximize2, Minimize2 } from 'lucide-react'
import type { CodeRef, ConfigRef, DagEdge } from '@athena/contracts/generated/shared-contracts'
import type {
  AnyDagNode,
  ResolvedDagNode,
  RunAttemptProjection,
  AgentSurfaceTarget,
  SessionSurfaceTarget,
} from '@/types'
import { useDiscoveryOptional, type DiscoveryView } from '@/context/DiscoveryContext'
import { cn } from '@/utils/cn'
import { ConfigPanelConfigTab, type RuntimeCodeSource } from './ConfigPanelViews'

interface ConfigPanelProps {
  node: AnyDagNode | null
  rightOffset?: number
  sourceId?: string | null
  effectiveNode?: ResolvedDagNode | null
  discoveryOverride?: DiscoveryView | null
  position?: { x: number; y: number } | null
  onClose: () => void
  attempt?: RunAttemptProjection | null
  dagEdges: DagEdge[]
  onNavigateToRun?: (runId: string) => void
  /** Compiled execution-plan node (run view) for the Node Details section. */
  executionPlanNode?: import('@/types').RunExecutionPlanNode | null
  /** Materialized runtime child count for this node (run view); gates the Body "Expand" action. */
  runtimeChildCount?: number | null
  /** Runtime status of this node, used to explain an empty fan-out. */
  runtimeNodeStatus?: string | null
  /** Open a nested canvas page for an expander (drill-in). */
  onDrillInto?: (page: import('./../dag/WorkflowDrillOverlay').DrillPage) => void
  /** Exact parent Run for the read-only node Sessions surface. */
  runId?: string | null
  /** Undefined for authored nodes; null while an executed node awaits an attempt. */
  runAttemptId?: string | null
  /** Immutable root code ref for the Run containing this node. */
  runRootCodeRef?: CodeRef | null
  /** Authored root branch for the Run, when it was launched from a branch. */
  runSourceBranch?: string | null
  runIsTerminal?: boolean
  onOpenArtifact?: (artifactId: string) => void
  /** Run-origin Session id when selecting it would change the active Session. */
  runSessionTargetId?: string | null
  onOpenSessionSurface?: (target: SessionSurfaceTarget) => void
  onOpenAgentSurface?: (target: AgentSurfaceTarget) => void
}

function isResolvedDagNode(node: AnyDagNode | null | undefined): node is ResolvedDagNode {
  return !!node && 'config' in node
}

function configPrimaryPath(configRef: ConfigRef | null | undefined): string | null {
  if (!configRef) return null
  const searchPath = configRef.search_path.replace(/^\/+|\/+$/g, '')
  const configName = configRef.config_name.replace(/^\//, '')
  if (!searchPath || !configName) return null
  return `${searchPath}/${configName}.yaml`
}

export default function ConfigPanel({
  node,
  rightOffset = 0,
  sourceId = null,
  effectiveNode = null,
  discoveryOverride = null,
  position,
  onClose,
  attempt,
  onNavigateToRun,
  executionPlanNode = null,
  runtimeChildCount = null,
  runtimeNodeStatus = null,
  onDrillInto,
  runId = null,
  runAttemptId,
  runRootCodeRef = null,
  runSourceBranch = null,
  runIsTerminal = false,
  onOpenArtifact,
  runSessionTargetId = null,
  onOpenSessionSurface,
  onOpenAgentSurface,
}: ConfigPanelProps) {
  const surfaceActive = useSurfaceActive()
  const [maximized, setMaximized] = useState(false)
  const isRunProjection = runId != null || executionPlanNode != null

  // Discovery is an authoring projection. Executed Run details must come only
  // from the Run's immutable plan and attempt projections.
  const liveDiscovery = useDiscoveryOptional()
  const discovery = discoveryOverride ?? liveDiscovery

  const discoveredBlock = useMemo(() => {
    if (isRunProjection || !node || !discovery) return null
    if (!node.block_key) return null
    return discovery.resolveBlockForNode({
      block_key: node.block_key,
      code_ref: 'code_ref' in node ? node.code_ref : null,
      authored_code_selector: 'authored_code_selector' in node ? node.authored_code_selector : null,
    }, sourceId)
  }, [discovery, isRunProjection, node, sourceId])
  const resolvedNode = useMemo<ResolvedDagNode | null>(
    () => (
      isRunProjection
        ? effectiveNode
        : (isResolvedDagNode(node) ? node : effectiveNode)
    ),
    [effectiveNode, isRunProjection, node],
  )
  const runtimeEnvironment = isRunProjection
    ? executionPlanNode?.environment ?? resolvedNode?.environment ?? null
    : resolvedNode?.environment ?? discoveredBlock?.environment ?? null
  const runtimeSecrets = isRunProjection
    ? executionPlanNode?.secrets ?? resolvedNode?.secrets ?? []
    : resolvedNode?.secrets ?? discoveredBlock?.secrets ?? []
  const projectedNodeCodeRef = isRunProjection && node && 'code_ref' in node
    ? node.code_ref ?? null
    : null
  const runtimeCodeRef = isRunProjection
    ? executionPlanNode?.code_ref ?? resolvedNode?.code_ref ?? projectedNodeCodeRef
    : null
  const authoredCodeSelector = executionPlanNode?.authored_code_selector ?? null
  const rootRepoMatches = Boolean(
    runtimeCodeRef && runRootCodeRef?.repo_url === runtimeCodeRef.repo_url,
  )
  const authoredSourceBranch = authoredCodeSelector
    && runtimeCodeRef
    && authoredCodeSelector.repo_url === runtimeCodeRef.repo_url
    && 'branch_name' in authoredCodeSelector
    && typeof authoredCodeSelector.branch_name === 'string'
    ? authoredCodeSelector.branch_name
    : null
  const sourceBranch = authoredSourceBranch
    ?? (rootRepoMatches && runRootCodeRef?.commit_sha === runtimeCodeRef?.commit_sha
      ? runSourceBranch
      : null)
  const runtimeCodeSource: RuntimeCodeSource | null = runtimeCodeRef
    ? {
        codeRef: runtimeCodeRef,
        sourceBranch,
        targetBranch: rootRepoMatches ? runSourceBranch : null,
        targetCommitSha: rootRepoMatches ? (runRootCodeRef?.commit_sha ?? null) : null,
      }
    : null

  // Discovery supplies resolved config alongside the block's explicit Hydra ConfigRef.
  const {
    configPath,
    fileConfig,
    includes,
    configSourceAvailability,
    configSourceCommitSha,
    configSourceRepoUrl,
    hasConfigEntry,
  } = useMemo(() => {
    if (isRunProjection) {
      return {
        configPath: configPrimaryPath(executionPlanNode?.config_ref),
        fileConfig: {},
        includes: [],
        configSourceAvailability: null,
        configSourceCommitSha: null,
        configSourceRepoUrl: null,
        hasConfigEntry: false,
      }
    }
    if (!node) {
      return {
        configPath: null,
        fileConfig: {},
        includes: [],
        configSourceAvailability: null,
        configSourceCommitSha: null,
        configSourceRepoUrl: null,
        hasConfigEntry: false,
      }
    }

    const configRef = discoveredBlock?.config ?? null
    const path = configPrimaryPath(configRef)
    const sourceId = discoveredBlock?.source_id ?? null
    const configEntry = node.block_key
      ? discovery?.resolveBlockConfigEntry(node.block_key, sourceId, configRef)
      : null
    const config: Record<string, unknown> = configEntry?.config ?? {}
    const source = [configEntry?.source_id, discoveredBlock?.source_id]
      .filter((sourceId): sourceId is string => Boolean(sourceId))
      .map((sourceId) => (
        discovery?.sources?.find((candidate) => candidate.source_id === sourceId) ?? null
      ))
      .find((candidate) => candidate != null) ?? null
    const attachmentSource = (
      source?.source_kind === 'attachment' && source.attachment_id
        ? source
        : null
    )

    // Extract $include if present
    const includeList = config.$include as string[] | undefined
    const cleanConfig = { ...config }
    delete cleanConfig.$include
    delete cleanConfig.$extends

    return {
      configPath: path,
      fileConfig: cleanConfig,
      includes: includeList ?? [],
      configSourceAvailability: attachmentSource?.availability ?? null,
      configSourceCommitSha: attachmentSource?.commit_sha ?? null,
      configSourceRepoUrl: attachmentSource?.repo_url ?? null,
      hasConfigEntry: configEntry != null && attachmentSource != null,
    }
  }, [discoveredBlock, discovery, executionPlanNode, isRunProjection, node])
  const configDisplayMode = isRunProjection
    ? (executionPlanNode || resolvedNode ? 'resolved' : 'blocked')
    : hasConfigEntry
      ? 'source_readonly'
      : resolvedNode
        ? 'resolved'
        : 'blocked'

  // Verified published source: show the commit as a compact chip; the repo URL
  // renders on its own line below the title.
  const effectiveCommitShort = useMemo(() => {
    if (isRunProjection) {
      return runtimeCodeRef?.commit_sha.trim().slice(0, 7) || null
    }
    if (configSourceAvailability !== 'effective_published') return null
    return configSourceCommitSha?.trim().slice(0, 7) || null
  }, [configSourceAvailability, configSourceCommitSha, isRunProjection, runtimeCodeRef])
  const effectiveRepoUrl = isRunProjection
    ? runtimeCodeRef?.repo_url ?? null
    : configSourceRepoUrl
      ?? (node && 'code_ref' in node ? node.code_ref?.repo_url ?? null : null)

  const config = useMemo(() => {
    if (configDisplayMode === 'source_readonly') {
      return fileConfig
    }
    if (configDisplayMode === 'resolved') {
      return executionPlanNode?.config ?? resolvedNode?.config ?? {}
    }
    return {}
  }, [configDisplayMode, executionPlanNode, fileConfig, resolvedNode])

  const configEntries = useMemo(() => Object.entries(config), [config])

  useEffect(() => {
    if (!surfaceActive || !node) return undefined

    const handleKeyDown = (event: KeyboardEvent) => {
      if (event.key !== 'Escape' || event.defaultPrevented) return
      if (document.querySelector('[role="dialog"][aria-modal="true"]')) return

      // When maximized, Esc restores the panel rather than closing it.
      if (maximized) {
        event.preventDefault()
        event.stopPropagation()
        event.stopImmediatePropagation()
        setMaximized(false)
        return
      }

      event.preventDefault()
      event.stopPropagation()
      event.stopImmediatePropagation()
      onClose()
    }

    document.addEventListener('keydown', handleKeyDown, { capture: true })
    return () => document.removeEventListener('keydown', handleKeyDown, { capture: true })
  }, [surfaceActive, node, onClose, maximized])

  const nodeOutputs = useMemo(() => {
    if (isRunProjection) return executionPlanNode?.output_names ?? []
    return discoveredBlock?.outputs ?? []
  }, [discoveredBlock, executionPlanNode, isRunProjection])
  const nodeInputNames = useMemo(
    () => (
      isRunProjection
        ? executionPlanNode?.input_names ?? []
        : (discoveredBlock?.inputs ?? []).map((input) => input.name)
    ),
    [discoveredBlock, executionPlanNode, isRunProjection],
  )

  // Input type declarations are not currently persisted in the Run plan.
  // Omit them rather than decorating historical attempt I/O with live metadata.
  const getInputSpec = useCallback(
    (inputName: string) => (
      isRunProjection
        ? undefined
        : (discoveredBlock?.inputs ?? []).find(i => i.name === inputName)
    ),
    [discoveredBlock, isRunProjection],
  )

  // Calculate panel position - stay near click, but ensure it fits on screen
  const panelStyle = useMemo(() => {
    if (!position) {
      // Fallback to center
      return {
        top: '50%',
        left: `calc(50% - ${rightOffset / 2}px)`,
        transform: 'translate(-50%, -50%)',
      }
    }

    const panelWidth = 400
    const panelHeight = 400
    const padding = 20
    const horizontalOffset = 120 // offset to the right of the block
    const verticalOffset = 40 // align near top of block

    // Start well to the right of the click
    let x = position.x + horizontalOffset
    let y = position.y - verticalOffset

    // Ensure panel stays on screen
    const canvasWidth = window.innerWidth - rightOffset
    if (x + panelWidth > canvasWidth - padding) {
      // Flip to left side of click with same offset
      x = position.x - panelWidth - horizontalOffset
    }
    x = Math.max(padding, Math.min(x, canvasWidth - padding - panelWidth))
    if (y + panelHeight > window.innerHeight - padding) {
      y = window.innerHeight - panelHeight - padding
    }
    if (y < padding) {
      y = padding
    }

    return {
      top: `${y}px`,
      left: `${x}px`,
      transform: 'none',
    }
  }, [position, rightOffset])

  const blockedConfigMessage = isRunProjection
    ? 'Immutable execution details are unavailable for this Run node.'
    : 'Effective config is unavailable because Athena could not resolve the authored source for this node.'

  if (!node) return null

  // Portal to body so the panel (and its maximized full-canvas state) escapes the
  // stacking context of whatever renders it — notably the z-30 drill overlay.
  return createPortal(
    <div hidden={!surfaceActive}>
      {/* Run navigation and the linked Agent drawer stay interactive. */}
      <div
        className={cn('fixed bottom-0 left-0 z-40', runId ? 'top-12' : 'top-0')}
        style={{ right: rightOffset }}
        onClick={onClose}
      />

      {/* Floating Panel — toggles to a near-fullscreen canvas overlay when maximized. */}
      <div
        className={cn(
          'fixed z-50 flex flex-col overflow-hidden border border-line bg-bg-secondary/95 shadow-elevated backdrop-blur-xl animate-fade-in transition-all duration-300 ease-out',
          maximized
            ? 'h-[calc(100vh-5rem)] max-h-none rounded-2xl'
            : 'h-[400px] max-h-[calc(100vh-2.5rem)] w-[400px] rounded-xl',
        )}
        data-config-panel-open="true"
        data-config-panel-maximized={maximized ? 'true' : undefined}
        style={maximized
          ? { top: '4rem', left: '1.5rem', width: `calc(100vw - 3rem - ${rightOffset}px)`, transform: 'none' }
          : { ...panelStyle, maxWidth: `calc(100vw - 40px - ${rightOffset}px)` }}
      >
        {/* Header */}
        <div className="shrink-0 border-b border-line/50 px-4 py-2.5">
          <div className="flex items-center justify-between">
            <div className="flex items-center gap-2 min-w-0">
              <Settings className="w-4 h-4 text-athena-500 flex-shrink-0" />
              <div className="min-w-0">
                <h3 className="font-medium text-fg truncate text-lg">
                  {(node as { label?: string | null }).label ?? node.entrypoint ?? node.id}
                </h3>
              </div>
            </div>
            <div className="flex items-center gap-1.5 flex-shrink-0">
              {effectiveCommitShort && (
                <span className="rounded bg-athena-500/10 px-1.5 py-0.5 text-[9px] font-mono font-medium text-athena-300">
                  @ {effectiveCommitShort}
                </span>
              )}
              <button
                onClick={() => setMaximized((value) => !value)}
                className="w-6 h-6 rounded bg-bg-tertiary/50 hover:bg-bg-tertiary flex items-center justify-center text-fg-muted hover:text-fg transition-colors"
                title={maximized ? 'Restore' : 'Expand to canvas'}
                aria-label={maximized ? 'Restore panel' : 'Expand panel to canvas'}
              >
                {maximized ? <Minimize2 className="w-3.5 h-3.5" /> : <Maximize2 className="w-3.5 h-3.5" />}
              </button>
              <button
                onClick={onClose}
                className="w-6 h-6 rounded bg-bg-tertiary/50 hover:bg-bg-tertiary flex items-center justify-center text-fg-muted hover:text-fg transition-colors"
              >
                <X className="w-3.5 h-3.5" />
              </button>
            </div>
          </div>
          {/* Code source identity belongs in the header; config provenance lives on Config. */}
          {effectiveRepoUrl && (
            <div className="mt-1.5 flex items-center gap-1.5 text-[10px] text-fg-subtle/80">
              <GitBranch className="w-3 h-3 flex-shrink-0" />
              <span className="font-mono truncate" title={effectiveRepoUrl}>{effectiveRepoUrl}</span>
            </div>
          )}
          {/* Resolution info (cached/seeded/skipped) */}
          {attempt && attempt.resolution !== 'executed' && (
            <div className="mt-1.5 flex items-center gap-2 text-[10px]">
              <span className={`flex items-center gap-1 ${
                attempt.resolution === 'cached' ? 'text-purple-400' :
                attempt.resolution === 'seeded' ? 'text-blue-400' :
                attempt.resolution === 'dep_failed' ? 'text-error' :
                'text-fg-muted'
              }`}>
                {attempt.resolution === 'cached' && <Database className="w-3 h-3" />}
                {attempt.resolution === 'seeded' && <GitFork className="w-3 h-3" />}
                {attempt.resolution === 'skipped' && <SkipForward className="w-3 h-3" />}
                {attempt.resolution === 'dep_failed' && <AlertCircle className="w-3 h-3" />}
                {{ cached: 'Cached', seeded: 'Seeded', skipped: 'Skipped', dep_failed: 'Upstream failed' }[attempt.resolution] ?? attempt.resolution}
              </span>
              {attempt.source_run_id && onNavigateToRun && (
                <button
                  onClick={(e) => {
                    e.stopPropagation()
                    onClose()
                    onNavigateToRun(attempt.source_run_id!)
                  }}
                  className={`${
                    attempt.resolution === 'cached' ? 'text-purple-400 hover:text-purple-300' :
                    'text-blue-400 hover:text-blue-300'
                  } flex items-center gap-1 transition-colors`}
                >
                  <ExternalLink className="w-3 h-3" />
                  <span>Source Run</span>
                </button>
              )}
            </div>
          )}
        </div>

        {/* Stable tab frame; each tab owns scrolling within the fixed panel body. */}
        <div className="min-h-0 flex-1 overflow-hidden">
          <ConfigPanelConfigTab
            configDisplayMode={configDisplayMode}
            blockedConfigMessage={blockedConfigMessage}
            configEntries={configEntries}
            configSourcePath={configPath}
            configSourceIncludes={includes}
            nodeInputNames={nodeInputNames}
            nodeOutputs={nodeOutputs}
            getInputSpec={getInputSpec}
            executionPlanNode={executionPlanNode}
            selectedGraphNode={node as import('@/types').RunGraphNode | null}
            selectedNodeId={node?.id ?? null}
            selectedNodeLabel={(node as { label?: string | null }).label ?? node.entrypoint ?? node.id}
            runtimeChildCount={runtimeChildCount}
            runtimeNodeStatus={runtimeNodeStatus}
            onDrillInto={onDrillInto}
            runtimeEnvironment={runtimeEnvironment}
            runtimeSecrets={runtimeSecrets}
            runtimeCodeSource={runtimeCodeSource}
            runId={runId}
            runAttemptId={runAttemptId}
            runIsTerminal={runIsTerminal}
            onOpenArtifact={onOpenArtifact}
            runSessionTargetId={runSessionTargetId}
            onOpenSessionSurface={onOpenSessionSurface}
            onOpenAgentSurface={onOpenAgentSurface}
          />
        </div>
      </div>
    </div>,
    document.body,
  )
}
