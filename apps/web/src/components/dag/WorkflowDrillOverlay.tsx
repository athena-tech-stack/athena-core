import { useSurfaceActive } from '@/context/SurfaceActivityContext'
import { useEffect, useState } from 'react'
import { ChevronLeft } from 'lucide-react'
import type { CodeRef, WorkflowGraphProjection } from '@athena/contracts/generated/shared-contracts'
import type { HoldInfo, RunRuntimeChildProjection, AgentSurfaceTarget, SessionSurfaceTarget, RunStatus } from '@/types'
import NestedWorkflowCanvas, { type NestedNodeSelection } from './NestedWorkflowCanvas'
import ConfigPanel from '@/components/panels/ConfigPanel'

/** One drill page: a static projected body (build) or an expander's runtime children (run). */
export type DrillPage =
  | { kind: 'static'; graph: WorkflowGraphProjection; label: string }
  | { kind: 'runtime'; parentNodeId: string; label: string }

interface WorkflowDrillOverlayProps {
  stack: DrillPage[]
  rightOffset?: number
  runtimeChildProjections?: Record<string, RunRuntimeChildProjection>
  runStatus?: RunStatus
  heldNodes?: Record<string, HoldInfo> | null
  onReleaseNode?: (nodeId: string) => void
  onBack: () => void
  onDrill: (page: DrillPage) => void
  runId?: string | null
  runRootCodeRef?: CodeRef | null
  runSourceBranch?: string | null
  runIsTerminal?: boolean
  onOpenArtifact?: (artifactId: string) => void
  runSessionTargetId?: string | null
  onOpenSessionSurface?: (target: SessionSurfaceTarget) => void
  onOpenAgentSurface?: (target: AgentSurfaceTarget) => void
}

/**
 * Full-bleed overlay covering the canvas: renders the top of the drill stack as
 * its own canvas (static body in build, runtime fan-out in run) with a floating
 * back button + breadcrumb. Clicking any node opens its read-only ConfigPanel
 * (leaf config, or an expander's resolved inputs + Body → Expand to drill deeper).
 * Back/Escape pops the panel first, then the page.
 */
export function WorkflowDrillOverlay({
  stack,
  rightOffset = 0,
  runtimeChildProjections = {},
  runStatus,
  heldNodes,
  onReleaseNode,
  onBack,
  onDrill,
  runId = null,
  runRootCodeRef = null,
  runSourceBranch = null,
  runIsTerminal = false,
  onOpenArtifact,
  runSessionTargetId = null,
  onOpenSessionSurface,
  onOpenAgentSurface,
}: WorkflowDrillOverlayProps) {
  const surfaceActive = useSurfaceActive()
  const depth = stack.length
  const [leaf, setLeaf] = useState<NestedNodeSelection | null>(null)

  // Reset the leaf panel whenever the active page changes.
  useEffect(() => { setLeaf(null) }, [depth])

  useEffect(() => {
    if (!surfaceActive || depth === 0) return
    const handler = (event: KeyboardEvent) => {
      if (event.key !== 'Escape') return
      // A maximized panel owns Esc (it restores itself) — don't pop the drill.
      if (document.querySelector('[data-config-panel-maximized="true"]')) return
      event.stopPropagation()
      if (leaf) setLeaf(null)
      else onBack()
    }
    window.addEventListener('keydown', handler, true)
    return () => window.removeEventListener('keydown', handler, true)
  }, [surfaceActive, depth, leaf, onBack])

  if (depth === 0) return null
  const top = stack[depth - 1]

  return (
    <div className="absolute inset-0 z-30 bg-bg">
      <NestedWorkflowCanvas
        key={depth}
        page={top}
        runtimeChildProjections={runtimeChildProjections}
        runStatus={runStatus}
        heldNodes={heldNodes}
        onReleaseNode={onReleaseNode}
        onSelectNode={setLeaf}
      />

      <div className="pointer-events-auto absolute left-2 top-2 z-10 flex items-center gap-2 rounded-lg border border-transparent bg-bg/70 px-1.5 py-1 backdrop-blur-sm transition-all duration-200 ease-out hover:border-line/70 hover:bg-bg/90 hover:shadow-lg">
        <button
          onClick={onBack}
          className="flex items-center gap-1 rounded px-1.5 py-0.5 text-xs font-medium text-fg-muted transition-colors hover:text-fg"
          title="Back"
          aria-label="Back"
        >
          <ChevronLeft className="h-3.5 w-3.5" />
          Back
        </button>
        <span className="max-w-[420px] truncate text-xs text-fg-subtle">
          {stack.map((page) => page.label).join('  ›  ')}
        </span>
      </div>

      {leaf && (
        <ConfigPanel
          node={leaf.node}
          rightOffset={rightOffset}
          executionPlanNode={leaf.executionPlanNode}
          dagEdges={leaf.dagEdges}
          position={leaf.position}
          runtimeChildCount={leaf.runtimeChildCount}
          runtimeNodeStatus={leaf.runtimeNodeStatus}
          onDrillInto={onDrill}
          onClose={() => setLeaf(null)}
          runId={runId}
          runAttemptId={leaf.runAttemptId}
          runRootCodeRef={runRootCodeRef}
          runSourceBranch={runSourceBranch}
          runIsTerminal={runIsTerminal}
          onOpenArtifact={onOpenArtifact}
          runSessionTargetId={runSessionTargetId}
          onOpenSessionSurface={onOpenSessionSurface}
          onOpenAgentSurface={onOpenAgentSurface}
        />
      )}
    </div>
  )
}
