import { memo } from 'react'
import { Handle, Position, NodeProps } from '@xyflow/react'
import { Hand, Package, Database, GitFork, Network, SkipForward, AlertTriangle } from 'lucide-react'
import type { AttemptRecoveryProjection, HoldInfo } from '@/types'
import { useShiftKey } from '@/hooks/useShiftKey'
import { cn } from '@/utils/cn'
import type { NodeExecutionPresentation, NodeProgressPresentation } from './nodePresentation'
import { kindVisual, type WorkflowNodeRole, type WorkflowNodeVisualKindType } from './nodeKinds'

export interface WorkflowNodeData {
  label: string
  filePath: string
  execution: NodeExecutionPresentation
  recovery?: AttemptRecoveryProjection
  /** Workflow node kind (`call` for leaves, expander kind otherwise). */
  kind?: string | null
  visualKind?: WorkflowNodeVisualKindType | null
  role?: WorkflowNodeRole | null
  /** Immediate materialized/body-node count for expanders or adaptive runtime callers. */
  childCount?: number | null
  artifactCount?: number
  sourceRunId?: string | null
  isAttached?: boolean
  heldInfo?: HoldInfo | null
  onReleaseNode?: (nodeId: string) => void
  nodeId?: string
  discoveryState?: 'active' | 'missing' | 'source_unavailable'
  discoveryMessage?: string | null
  canAttach?: boolean
}

function NodeProgress({ progress, compact = false }: { progress: NodeProgressPresentation; compact?: boolean }) {
  const fillClass = {
    active: 'bg-athena-500 transition-all duration-300',
    complete: 'bg-success',
    partial: 'bg-fg-subtle',
    paused: 'bg-amber-400',
  }[progress.mode]
  return (
    <div className={compact ? 'flex items-center gap-1.5' : 'mt-2'}>
      <div
        className={cn('bg-bg-tertiary rounded-full overflow-hidden', compact ? 'h-1 flex-1' : 'h-1.5')}
        role="progressbar"
        aria-label={`${progress.mode} progress`}
        aria-valuemin={0}
        aria-valuemax={100}
        aria-valuenow={progress.percent ?? undefined}
      >
        {progress.percent === null ? (
          <div className="h-full w-[40%] bg-athena-500/60 rounded-full animate-indeterminate" />
        ) : (
          <div className={cn('h-full', fillClass)} style={{ width: `${progress.percent}%` }} />
        )}
      </div>
      {progress.label && (
        <div className={compact ? 'text-[10px] text-fg-muted flex-shrink-0' : 'flex items-center justify-between mt-1'}>
          <span className="text-[10px] text-fg-muted truncate max-w-[120px]">{progress.label}</span>
          {!compact && <span className="text-[10px] text-fg-subtle">{progress.percent}%</span>}
        </div>
      )}
    </div>
  )
}

function WorkflowNode({ data, selected }: NodeProps) {
  // Type assertion: @xyflow/react's NodeProps.data is Record<string, unknown>
  // but we know the actual shape from node creation in DagCanvas
  const nodeData = data as unknown as WorkflowNodeData
  const shiftPressed = useShiftKey()
  const visual = kindVisual({
    role: nodeData.role ?? null,
    visualKind: nodeData.visualKind ?? null,
  })
  const isExpander = visual.isExpander
  const { execution } = nodeData
  const childProgress = isExpander ? execution.childProgress : null
  const expanderSummary = !isExpander
    ? null
    : nodeData.childCount != null
      ? `body ${nodeData.childCount} ${nodeData.childCount === 1 ? 'node' : 'nodes'}`
      : nodeData.visualKind != null
        ? visual.label.toLowerCase()
        : null
  const isMissing = nodeData.discoveryState === 'missing'
  const isSourceUnavailable = nodeData.discoveryState === 'source_unavailable'
  const hasDiscoveryWarning = isMissing || isSourceUnavailable
  const canAttach = nodeData.canAttach ?? !hasDiscoveryWarning
  const visibleResolution = execution.resolution?.kind ?? null
  const resolutionLabel = execution.resolution?.label ?? null
  const materializedChildLabel = nodeData.childCount === 1
    ? '1 materialized child node'
    : `${nodeData.childCount ?? 0} materialized child nodes`
  return (
    <div
      className={cn(
        'px-4 py-2 rounded-lg border min-w-[180px]',
        'bg-bg-secondary',
        isMissing && 'border-dashed border-amber-500/60 opacity-60',
        isSourceUnavailable && 'border-line hover:border-line-hover',
        !hasDiscoveryWarning && 'border-line',
        selected && !isMissing && 'ring-2 ring-athena-500 ring-offset-2 ring-offset-bg',
        'transition-all duration-200',
        !isMissing && !isSourceUnavailable && 'hover:border-line-hover',
        !isMissing && shiftPressed && canAttach && 'hover:shadow-glow-sm',
        isMissing && 'cursor-default',
        isExpander && !hasDiscoveryWarning && visual.accentClass,
        nodeData.isAttached && !hasDiscoveryWarning && 'ring-1 ring-athena-400/60 shadow-glow-sm'
      )}
      title={
        hasDiscoveryWarning
          ? nodeData.discoveryMessage ?? undefined
          : isExpander
            ? visual.tooltip
            : undefined
      }
    >
      {/* Input handle - invisible but functional for edge anchoring */}
      <Handle
        type="target"
        position={Position.Top}
        className="!w-0 !h-0 !min-w-0 !min-h-0 !border-0 !bg-transparent"
      />

      {/* Node header with label and badges */}
      <div className="flex items-center justify-between gap-2">
        <div className="flex items-center gap-2 min-w-0">
          {isExpander ? (
            <visual.Icon className={`w-3.5 h-3.5 flex-shrink-0 ${visual.iconClass}`} />
          ) : (
            <div className={`w-2 h-2 rounded-full flex-shrink-0 ${execution.dotClass}`} />
          )}
          <span className="text-sm font-mono text-fg truncate">{nodeData.label}</span>
        </div>

        {/* Right side badges */}
        <div className="flex items-center gap-1.5 flex-shrink-0">
          {nodeData.recovery && nodeData.recovery.retry_count > 0 && (
            <span className="text-xs text-fg-subtle">
              {nodeData.recovery.retry_count} {nodeData.recovery.retry_count === 1 ? 'retry' : 'retries'}
            </span>
          )}
          {/* Orphan warning */}
          {hasDiscoveryWarning && (
            <div className="text-amber-400" title={nodeData.discoveryMessage ?? undefined}>
              <AlertTriangle className="w-3.5 h-3.5" />
            </div>
          )}

          {/* Held node indicator — click to release */}
          {execution.phase === 'held' && nodeData.heldInfo && (
            <button
              className="text-orange-400 hover:text-orange-300 hover:scale-110 transition-all cursor-pointer"
              title={`Held by gate: ${nodeData.heldInfo.gate_name} — click to release`}
              onClick={(e) => {
                e.stopPropagation()
                nodeData.onReleaseNode?.(nodeData.nodeId!)
              }}
            >
              <Hand className="w-3.5 h-3.5" />
            </button>
          )}

          {/* Adaptive leaves expose their runtime materialization without changing canvas shape. */}
          {!isExpander && nodeData.childCount != null && nodeData.childCount > 0 && (
            <div
              className="flex items-center gap-0.5 text-athena-400"
              aria-label={materializedChildLabel}
              title={materializedChildLabel}
            >
              <Network className="h-3.5 w-3.5" />
              <span className="text-[10px] font-medium">{nodeData.childCount}</span>
            </div>
          )}

          {/* Artifact count badge */}
          {nodeData.artifactCount !== undefined && nodeData.artifactCount > 0 && (
            <div
              className="flex items-center gap-0.5 text-green-400"
              title={`${nodeData.artifactCount} artifact(s)`}
            >
              <Package className="w-3.5 h-3.5" />
              <span className="text-[10px] font-medium">{nodeData.artifactCount}</span>
            </div>
          )}

          {/* Resolution badge (cached/seeded/skipped). Dependency failures stay plain on the canvas. */}
          {visibleResolution && (
            <div
              className={`flex items-center gap-0.5 ${
                visibleResolution === 'cached' ? 'text-purple-400' :
                visibleResolution === 'seeded' ? 'text-blue-400' :
                'text-fg-subtle'
              }`}
              aria-label={resolutionLabel ?? undefined}
              title={(resolutionLabel ?? visibleResolution) + (nodeData.sourceRunId ? ' (click node for source run link)' : '')}
            >
              {visibleResolution === 'cached' && <Database className="w-3.5 h-3.5" />}
              {visibleResolution === 'seeded' && <GitFork className="w-3.5 h-3.5" />}
              {visibleResolution === 'skipped' && <SkipForward className="w-3.5 h-3.5" />}
            </div>
          )}
        </div>
      </div>

      {/* Expander summary (static body size / kind) + runtime fan-out progress */}
      {isExpander && (expanderSummary || childProgress) && (
        <div className="mt-1.5 pl-5 space-y-1">
          {expanderSummary && (
            <div className="text-[10px] text-fg-subtle truncate">{expanderSummary}</div>
          )}
          {childProgress && <NodeProgress progress={childProgress} compact />}
        </div>
      )}

      {execution.progress && <NodeProgress progress={execution.progress} />}

      {/* Output handle - invisible but functional for edge anchoring */}
      <Handle
        type="source"
        position={Position.Bottom}
        className="!w-0 !h-0 !min-w-0 !min-h-0 !border-0 !bg-transparent"
      />
    </div>
  )
}

export default memo(WorkflowNode)
