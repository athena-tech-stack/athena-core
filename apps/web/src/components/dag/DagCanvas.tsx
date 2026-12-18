import { sharedTheme } from '@athena/frontend/tokens.js'
import CanvasBackground from '@/components/ui/CanvasBackground'
import { presentDagEdges, markerSignature } from './edgePresentation'
import { useMemo, useCallback, useState, useEffect, useRef, useContext } from 'react'
import { QueryClientContext } from '@tanstack/react-query'
import { useLatestProgress, runKeys } from '@/api/hooks'
import {
  ReactFlow,
  Controls,
  MiniMap,
  useNodesState,
  useEdgesState,
  Node,
  Edge,
  MarkerType,
  type ReactFlowInstance,
} from '@xyflow/react'
import '@xyflow/react/dist/style.css'
import dagre from 'dagre'
import WorkflowNode, { type WorkflowNodeData } from './WorkflowNode'
import { deriveNodePresentation, sameNodePresentation, type ProgressData } from './nodePresentation'
import InputsNode from './InputsNode'
import OutputsNode from './OutputsNode'
import { INPUTS_NODE_ID, OUTPUTS_NODE_ID } from './nodeKinds'
import { buildSyntheticInputs, buildSyntheticOutputs, inputsNodeHeight } from './inputsNodeData'
import { WorkflowDrillOverlay, type DrillPage } from './WorkflowDrillOverlay'
import ConfigPanel from '@/components/panels/ConfigPanel'
import { useAgentAttachmentsOptional } from '@/context/AgentAttachmentContext'
import { getRunInspectDagSpec } from '@/utils/runInspect'
import { runSourceBranchName } from '@/utils/runSource'
import { buildRunNodeAttachment } from '@/types/attachments'
import type {
  Event,
  RunGraphNode,
  RunGraphProjection,
  RunAttemptProjection,
  Artifact,
  RunStatus,
  HoldInfo,
  PauseGateInfo,
  AgentSurfaceTarget,
  SessionSurfaceTarget,
  RunInspect,
} from '@/types'
import { api, formatApiErrorMessage } from '@/api/client'
import RunDecisionDialog from '@/components/run/RunDecisionDialog'
import { Hand, Pause, X } from 'lucide-react'

interface DagCanvasProps {
  dagSpec: RunGraphProjection
  runInspect?: RunInspect
  events?: Event[]
  attempts: RunAttemptProjection[]
  runId?: string
  runStatus?: RunStatus
  runIsTerminal?: boolean
  artifacts?: Artifact[]
  rightOffset?: number
  leftOffset?: number
  heldNodes?: Record<string, HoldInfo> | null
  pauseGate?: PauseGateInfo | null
  onNavigateToRun?: (runId: string) => void
  onOpenArtifact?: (artifactId: string) => void
  runSessionTargetId?: string | null
  onOpenSessionSurface?: (target: SessionSurfaceTarget) => void
  onOpenAgentSurface?: (target: AgentSurfaceTarget) => void
  onControlError?: (message: string) => void
}

// Node dimensions for layout calculation
const NODE_WIDTH = 160
const NODE_HEIGHT = 40

function getLayoutedElements(nodes: Node[], edges: Edge[]): Node[] {
  const g = new dagre.graphlib.Graph().setDefaultEdgeLabel(() => ({}))

  g.setGraph({
    rankdir: 'TB', // Top to bottom
    nodesep: 80,   // Horizontal spacing between nodes
    ranksep: 100,  // Vertical spacing between ranks
  })

  const heightOf = (node: Node): number =>
    (node.data as { layoutHeight?: number })?.layoutHeight || NODE_HEIGHT

  nodes.forEach((node) => {
    g.setNode(node.id, { width: NODE_WIDTH, height: heightOf(node) })
  })

  edges.forEach((edge) => {
    g.setEdge(edge.source, edge.target)
  })

  dagre.layout(g)

  return nodes.map((node) => {
    const nodeWithPosition = g.node(node.id)
    return {
      ...node,
      position: {
        x: nodeWithPosition.x - NODE_WIDTH / 2,
        y: nodeWithPosition.y - heightOf(node) / 2,
      },
    }
  })
}

const nodeTypes = {
  workflow: WorkflowNode,
  inputs: InputsNode,
  outputs: OutputsNode,
}

export default function DagCanvas({
  dagSpec,
  runInspect,
  events = [],
  attempts,
  runId,
  runStatus,
  runIsTerminal = false,
  artifacts = [],
  rightOffset = 0,
  leftOffset = 0,
  heldNodes,
  pauseGate,
  onNavigateToRun,
  onOpenArtifact,
  runSessionTargetId = null,
  onOpenSessionSurface,
  onOpenAgentSurface,
  onControlError,
}: DagCanvasProps) {
  const [isViewReady, setIsViewReady] = useState(false)
  const rfInstanceRef = useRef<ReactFlowInstance | null>(null)
  const [selectedNode, setSelectedNode] = useState<RunGraphNode | null>(null)
  const [panelPosition, setPanelPosition] = useState<{ x: number; y: number } | null>(null)
  const [drillStack, setDrillStack] = useState<DrillPage[]>([])
  const pushDrill = useCallback((page: DrillPage) => {
    setDrillStack((stack) => [...stack, page])
    // Close the node panel — the drill overlay takes over the canvas.
    setSelectedNode(null)
    setPanelPosition(null)
  }, [])
  const dagNodes = useMemo(() => dagSpec.nodes ?? [], [dagSpec.nodes])
  const dagEdges = useMemo(() => dagSpec.edges ?? [], [dagSpec.edges])
  const runRootCodeRef = runInspect?.execution_plan_payload?.root_code_ref ?? null
  const runSourceBranch = runInspect ? runSourceBranchName(runInspect) : null
  const runtimeChildCountByParent = useMemo(() => {
    const counts: Record<string, number> = {}
    for (const [parentNodeId, projection] of Object.entries(
      runInspect?.runtime_child_projections ?? {},
    )) {
      counts[parentNodeId] = projection.children.length
    }
    return counts
  }, [runInspect])

  // Synthetic Inputs node + input_ref edges, rendered from the projected graph interface.
  const syntheticInputs = useMemo(() => {
    const values = runInspect?.execution_plan_payload?.input_values ?? {}
    return buildSyntheticInputs(dagSpec.interface_inputs, values, 'run')
  }, [dagSpec.interface_inputs, runInspect])

  const syntheticOutputs = useMemo(
    () => buildSyntheticOutputs(dagSpec.interface_outputs),
    [dagSpec.interface_outputs],
  )

  // Hide synthetic input/output edges when their node isn't rendered.
  const visibleDagEdges = useMemo(
    () => dagEdges.filter((edge) => {
      if ((edge.from_node === INPUTS_NODE_ID || edge.to_node === INPUTS_NODE_ID) && syntheticInputs.length === 0) {
        return false
      }
      if ((edge.from_node === OUTPUTS_NODE_ID || edge.to_node === OUTPUTS_NODE_ID) && syntheticOutputs.length === 0) {
        return false
      }
      return true
    }),
    [dagEdges, syntheticInputs, syntheticOutputs],
  )

  // Attachments context (optional - canvas can work without provider)
  const attachmentsContext = useAgentAttachmentsOptional()
  const canAttach = attachmentsContext?.canAttach ?? false
  const addAttachment = attachmentsContext?.addAttachment
  const removeAttachment = attachmentsContext?.removeAttachment
  const isAttached = attachmentsContext?.isAttached

  // Latest progress per node from server (survives page refresh)
  const { data: latestProgressData } = useLatestProgress(runId || '')

  // Derive progress data: server-side latest as base, live events as overlay.
  const progressByStep = useMemo(() => {
    const progress: Record<string, ProgressData> = {}

    // 1. Initialize from server-side latest progress (always correct, even after refresh)
    if (latestProgressData?.progress) {
      for (const [nodeId, entry] of Object.entries(latestProgressData.progress)) {
        if (entry.current !== undefined && entry.total !== undefined) {
          progress[nodeId] = {
            current: entry.current,
            total: entry.total,
            message: entry.message ?? undefined,
          }
        }
      }
    }

    // 2. Overlay with live events (real-time updates during active Runs).
    events.forEach(event => {
      if (event.event_type === 'progress' && event.node_id) {
        const payload = event.payload as { current?: number; total?: number; message?: string }
        if (payload.current !== undefined && payload.total !== undefined) {
          progress[event.node_id] = {
            current: payload.current,
            total: payload.total,
            message: payload.message,
          }
        }
      }
    })
    return progress
  }, [latestProgressData, events])

  // Select one attempt per node for status, resolution, and child counts alike.
  const latestAttemptsByNode = useMemo(() => {
    const latest = new Map<string, RunAttemptProjection>()
    attempts.forEach((attempt) => {
      const current = latest.get(attempt.node_id)
      if (!current || attempt.attempt_number >= current.attempt_number) latest.set(attempt.node_id, attempt)
    })
    return latest
  }, [attempts])

  const nodeAttachmentFor = useCallback((node: RunGraphNode) => (
    runId
      ? buildRunNodeAttachment(node, {
          runId,
          status: latestAttemptsByNode.get(node.id)?.status,
        })
      : null
  ), [runId, latestAttemptsByNode])
  // Runtime fan-out aggregate per expander: derive progress from the exact
  // server-projected children for the selected parent attempt so the progress
  // bar matches the drilldown child list instead of mixing historical attempts.
  const childProgressByParent = useMemo(() => {
    const map: Record<string, { done: number; total: number }> = {}
    const projections = runInspect?.runtime_child_projections
    if (projections) {
      for (const [parentNodeId, projection] of Object.entries(projections)) {
        if (projection.children.length === 0) continue
        let done = 0
        for (const child of projection.children) {
          if (child.status === 'succeeded') done += 1
        }
        map[parentNodeId] = { done, total: projection.children.length }
      }
      return map
    }
    latestAttemptsByNode.forEach((attempt) => {
      const parent = attempt.parent_node_id
      if (!parent) return
      const entry = map[parent] ?? { done: 0, total: 0 }
      entry.total += 1
      if (attempt.status === 'succeeded') entry.done += 1
      map[parent] = entry
    })
    return map
  }, [runInspect, latestAttemptsByNode])

  // Count artifacts per step
  const artifactCountByStep = useMemo(() => {
    const counts: Record<string, number> = {}
    artifacts.forEach(a => {
      if (a.node_id) {
        counts[a.node_id] = (counts[a.node_id] ?? 0) + 1
      }
    })
    return counts
  }, [artifacts])

  const executionByNode = useMemo(() => Object.fromEntries([...new Set([
    ...dagNodes.map((node) => node.id),
    ...latestAttemptsByNode.keys(),
  ])].map((nodeId) => {
    const attempt = latestAttemptsByNode.get(nodeId)
    return [nodeId, deriveNodePresentation({
      status: attempt?.status,
      resolution: attempt?.resolution,
      progress: progressByStep[nodeId],
      childProgress: childProgressByParent[nodeId],
      heldInfo: heldNodes?.[nodeId],
      runStatus,
    })]
  })), [dagNodes, latestAttemptsByNode, progressByStep, childProgressByParent, heldNodes, runStatus])

  const [releaseReview, setReleaseReview] = useState<{
    runId: string; nodeId: string; reviewId: string
  } | null>(null)
  const [releaseError, setReleaseError] = useState<{ runId: string; message: string } | null>(null)
  const reviewHold = releaseReview?.runId === runId && releaseReview
    ? heldNodes?.[releaseReview.nodeId] : undefined
  const queryClient = useContext(QueryClientContext)
  const invalidateReleasedRun = useCallback((targetRunId: string) => {
    if (!queryClient) return
    void queryClient.invalidateQueries({ queryKey: runKeys.detail(targetRunId) })
    void queryClient.invalidateQueries({ queryKey: runKeys.overlay(targetRunId) })
  }, [queryClient])
  const handleReleaseNode = useCallback(async (nodeId: string) => {
    const hold = heldNodes?.[nodeId]
    if (!runId || !hold) return
    setReleaseError(null)
    if (hold.input_schema_json) {
      setReleaseReview({ runId, nodeId, reviewId: hold.review_id })
      return
    }
    try {
      await api.releaseNodes(runId, { [nodeId]: hold.review_id })
      invalidateReleasedRun(runId)
    } catch (error) {
      const message = formatApiErrorMessage(error, 'Couldn’t release node.')
      if (onControlError) {
        onControlError(message)
      } else {
        setReleaseError({ runId, message })
      }
    }
  }, [runId, heldNodes, onControlError, invalidateReleasedRun])

  // Convert DAG spec to React Flow nodes with dagre layout
  const initialNodes: Node[] = useMemo(() => {
    if (!dagNodes.length) return []

    // Build nodes with placeholder positions
    const rawNodes: Node[] = dagNodes.map((node) => {
      const nodeAttachment = nodeAttachmentFor(node)
      return {
        id: node.id,
        type: 'workflow',
        position: { x: 0, y: 0 },
        data: {
          label: node.label ?? node.id,
          filePath: node.file_path ?? '',
          kind: node.kind ?? null,
          visualKind: node.visual_kind ?? null,
          role: node.role ?? null,
          childCount: runtimeChildCountByParent[node.id] ?? node.child_count ?? null,
          execution: executionByNode[node.id],
          recovery: latestAttemptsByNode.get(node.id)?.recovery,
          artifactCount: artifactCountByStep[node.id] ?? 0,
          sourceRunId: latestAttemptsByNode.get(node.id)?.source_run_id,
          isAttached: nodeAttachment ? isAttached?.(nodeAttachment) ?? false : false,
          nodeId: node.id,
          heldInfo: heldNodes?.[node.id] ?? null,
          onReleaseNode: handleReleaseNode,
        },
      }
    })

    if (syntheticInputs.length > 0) {
      rawNodes.unshift({
        id: INPUTS_NODE_ID,
        type: 'inputs',
        position: { x: 0, y: 0 },
        data: {
          mode: 'run',
          inputs: syntheticInputs,
          layoutHeight: inputsNodeHeight(syntheticInputs.length),
        },
      })
    }

    if (syntheticOutputs.length > 0) {
      rawNodes.push({
        id: OUTPUTS_NODE_ID,
        type: 'outputs',
        position: { x: 0, y: 0 },
        data: {
          mode: 'run',
          outputs: syntheticOutputs,
          layoutHeight: inputsNodeHeight(syntheticOutputs.length),
        },
      })
    }

    // Build edges for layout calculation.
    const rawEdges: Edge[] = visibleDagEdges.map((edge, i) => ({
      id: `layout-${i}`,
      source: edge.from_node,
      target: edge.to_node,
    }))

    return getLayoutedElements(rawNodes, rawEdges)
  }, [dagNodes, visibleDagEdges, executionByNode, latestAttemptsByNode, artifactCountByStep, isAttached, heldNodes, handleReleaseNode, nodeAttachmentFor, syntheticInputs, syntheticOutputs, runtimeChildCountByParent])

  // Convert DAG spec to React Flow edges
  const isPaused = runStatus === 'paused'
  const hasHeldNodes = heldNodes && Object.keys(heldNodes).length > 0

  const initialEdges: Edge[] = useMemo(() => {
    if (!visibleDagEdges.length) return []
    return visibleDagEdges.map((edge, index) => {
      const source = executionByNode[edge.from_node] ?? deriveNodePresentation()
      const edgeColor = source.color
      return {
        id: `e-${index}`,
        source: edge.from_node,
        target: edge.to_node,
        // Don't specify sourceHandle/targetHandle — WorkflowNode has single generic handles
        animated: source.active,
        markerEnd: {
          type: MarkerType.ArrowClosed,
          width: 16,
          height: 16,
          color: edgeColor,
        },
        style: {
          strokeDasharray: source.frozen ? '5 5' : undefined,
        },
      }
    })
  }, [visibleDagEdges, executionByNode])

  const [nodes, setNodes, onNodesChange] = useNodesState(initialNodes)
  const [edges, setEdges, onEdgesChange] = useEdgesState(initialEdges)
  const renderedEdges = useMemo(() => presentDagEdges(edges), [edges])


  // Preserve React Flow positions and measurements on data-only updates.
  // Structural changes may replace nodes.
  useEffect(() => {
    setNodes(prev => {
      // Structural change (dag spec changed) — full replace needed
      if (prev.length !== initialNodes.length) return initialNodes

      let anyChanged = false
      const updated = prev.map((prevNode, i) => {
        const nextNode = initialNodes[i]
        if (!nextNode || prevNode.id !== nextNode.id) {
          anyChanged = true
          return nextNode || prevNode
        }

        if (nextNode.type === 'inputs' || nextNode.type === 'outputs') {
          const payloadKey = nextNode.type === 'inputs' ? 'inputs' : 'outputs'
          if (
            prevNode.data.mode === nextNode.data.mode &&
            prevNode.data.layoutHeight === nextNode.data.layoutHeight &&
            prevNode.data[payloadKey] === nextNode.data[payloadKey]
          ) {
            return prevNode
          }

          anyChanged = true
          return { ...prevNode, data: nextNode.data }
        }

        const pd = prevNode.data as unknown as WorkflowNodeData
        const nd = nextNode.data as unknown as WorkflowNodeData

        // Compare display-relevant fields only
        if (
          sameNodePresentation(pd.execution, nd.execution) &&
          pd.recovery === nd.recovery &&
          pd.artifactCount === nd.artifactCount &&
          pd.sourceRunId === nd.sourceRunId &&
          pd.label === nd.label &&
          pd.filePath === nd.filePath &&
          pd.kind === nd.kind &&
          pd.visualKind === nd.visualKind &&
          pd.role === nd.role &&
          pd.childCount === nd.childCount &&
          pd.isAttached === nd.isAttached &&
          pd.onReleaseNode === nd.onReleaseNode &&
          pd.heldInfo === nd.heldInfo
        ) {
          return prevNode // Same data — keep reference, skip re-render
        }

        anyChanged = true
        return { ...prevNode, data: nextNode.data }
      })

      return anyChanged ? updated : prev
    })
  }, [initialNodes, setNodes])

  // Sync edge styles only — same diffing approach as nodes
  useEffect(() => {
    setEdges(prev => {
      if (prev.length !== initialEdges.length) return initialEdges

      let anyChanged = false
      const updated = prev.map((prevEdge, i) => {
        const nextEdge = initialEdges[i]
        if (!nextEdge || prevEdge.id !== nextEdge.id) {
          anyChanged = true
          return nextEdge || prevEdge
        }

        if (
          prevEdge.animated === nextEdge.animated &&
          markerSignature(prevEdge.markerEnd) === markerSignature(nextEdge.markerEnd) &&
          prevEdge.style?.strokeDasharray === nextEdge.style?.strokeDasharray
        ) {
          return prevEdge
        }

        anyChanged = true
        return { ...prevEdge, animated: nextEdge.animated, style: nextEdge.style, markerEnd: nextEdge.markerEnd }
      })

      return anyChanged ? updated : prev
    })
  }, [initialEdges, setEdges])

  // Re-trigger fitView after initialization to handle cases where the container
  // dimensions aren't available during initial mount (e.g., after conditional
  // rendering swap from spinner to canvas).
  const handleInit = useCallback((instance: ReactFlowInstance) => {
    rfInstanceRef.current = instance
    // Double requestAnimationFrame ensures one full paint cycle has passed,
    // allowing the browser to compute flex layout and the ResizeObserver to
    // update ReactFlow's internal dimensions.
    requestAnimationFrame(() => {
      requestAnimationFrame(() => {
        instance.fitView({ padding: 0.3, maxZoom: 1 })
        // Shift viewport left to compensate for sidebar, so nodes align
        // with the same visual position as the Workspace tab canvas
        if (leftOffset > 0) {
          const vp = instance.getViewport()
          instance.setViewport({ x: vp.x - leftOffset / 2, y: vp.y, zoom: vp.zoom })
        }
        setIsViewReady(true)
      })
    })
  }, [leftOffset])

  const selectedInspectNode = useMemo(
    () => {
      if (!selectedNode) return null
      const resolvedDagSpec = getRunInspectDagSpec(runInspect)
      return resolvedDagSpec?.nodes.find((node) => node.id === selectedNode.id) ?? null
    },
    [runInspect, selectedNode],
  )

  // Raw compiled execution node (includes expanders, unlike the leaf-filtered
  // inspect dag spec) — powers the ConfigPanel "Node" details section.
  const selectedExecutionPlanNode = useMemo(
    () => (
      selectedNode
        ? runInspect?.execution_plan_payload?.execution?.[selectedNode.id] ?? null
        : null
    ),
    [runInspect, selectedNode],
  )
  const selectedStepAttempt = useMemo(
    () => (selectedNode ? latestAttemptsByNode.get(selectedNode.id) ?? null : null),
    [selectedNode, latestAttemptsByNode],
  )

  const onNodeClick = useCallback((event: React.MouseEvent, node: Node) => {
    const dagNode = dagNodes.find((candidate) => candidate.id === node.id)
    if (!dagNode) return
    const nodeAttachment = nodeAttachmentFor(dagNode)

    // Shift+Click: toggle attach to agent without opening ConfigPanel or selecting
    if (
      event.shiftKey
      && addAttachment
      && canAttach
      && nodeAttachment
    ) {
      event.stopPropagation() // Prevent React Flow selection
      if (isAttached?.(nodeAttachment)) {
        removeAttachment?.(nodeAttachment)
      } else {
        addAttachment(nodeAttachment)
      }
      return
    }

    // Normal click: open ConfigPanel positioned near the click
    setPanelPosition({ x: event.clientX, y: event.clientY })
    setSelectedNode(dagNode)
  }, [
    addAttachment,
    canAttach,
    dagNodes,
    isAttached,
    nodeAttachmentFor,
    removeAttachment,
  ])

  // Click on empty canvas area to deselect
  const onPaneClick = useCallback(() => {
    setSelectedNode(null)
    setPanelPosition(null)
    // Deselect all nodes in React Flow
    setNodes((nds) => nds.map((n) => ({ ...n, selected: false })))
  }, [setNodes])

  return (
    <div
      className="w-full h-full bg-bg relative"
      style={{ opacity: isViewReady ? 1 : 0 }}
    >
      {releaseReview && reviewHold?.input_schema_json && releaseReview.reviewId === reviewHold.review_id && (
        <RunDecisionDialog
          key={JSON.stringify([releaseReview.runId, releaseReview.nodeId, releaseReview.reviewId])}
          title={`Release ${releaseReview.nodeId}`}
          action="Release"
          schema={reviewHold.input_schema_json}
          onSubmit={async (input) => {
            await api.releaseNodes(releaseReview.runId, { [releaseReview.nodeId]: releaseReview.reviewId }, input)
            invalidateReleasedRun(releaseReview.runId)
          }}
          onClose={() => setReleaseReview(current => current === releaseReview ? null : current)}
        />
      )}
      {releaseError && releaseError.runId === runId && (
        <div
          role="alert"
          className="absolute top-12 left-1/2 -translate-x-1/2 z-10 flex items-center gap-2 rounded-md border border-error/35 bg-bg-secondary/95 px-3 py-1.5 text-xs text-error shadow-sm backdrop-blur-sm"
        >
          <span>{releaseError.message}</span>
          <button
            type="button"
            aria-label="Dismiss release error"
            className="text-error/70 hover:text-error"
            onClick={() => setReleaseError(null)}
          >
            <X className="w-3.5 h-3.5" />
          </button>
        </div>
      )}
      {(isPaused || hasHeldNodes) && (
        <div className="absolute top-3 left-1/2 -translate-x-1/2 z-10 flex items-center gap-2">
          {isPaused && (
            <div
              className="flex items-center gap-1.5 px-3 py-1 rounded-full border border-orange-400/40 bg-orange-400/10 text-orange-400 text-xs font-medium backdrop-blur-sm"
              title={pauseGate ? `Paused by gate ${pauseGate.gate_name}` : undefined}
            >
              <Pause className="w-3 h-3" />
              Run Paused
            </div>
          )}
          {hasHeldNodes && (
            <div className="flex items-center gap-1.5 px-3 py-1 rounded-full border border-orange-400/40 bg-orange-400/10 text-orange-400 text-xs font-medium backdrop-blur-sm">
              <Hand className="w-3 h-3" />
              {Object.keys(heldNodes!).length} Node{Object.keys(heldNodes!).length > 1 ? 's' : ''} Held
            </div>
          )}
        </div>
      )}
      <ReactFlow
        nodes={nodes}
        edges={renderedEdges}
        onNodesChange={onNodesChange}
        onEdgesChange={onEdgesChange}
        onNodeClick={onNodeClick}
        onPaneClick={onPaneClick}
        nodeTypes={nodeTypes}
        onInit={handleInit}
        attributionPosition="bottom-right"
        proOptions={{ hideAttribution: true }}
        minZoom={0.1}
        maxZoom={2}
      >
        <CanvasBackground />
        {nodes.length > 0 && (
          <>
            <Controls />
            <MiniMap
              nodeColor={(node) => {
                const execution = (node.data as unknown as Partial<WorkflowNodeData>).execution
                return execution?.color ?? sharedTheme.colors.fg.subtle
              }}
              maskColor="rgba(13, 13, 15, 0.9)"
              pannable
              zoomable
              className="agent-panel-motion"
              style={{ right: rightOffset + 10 }}
            />
          </>
        )}
      </ReactFlow>
      {selectedNode && (
        <ConfigPanel
          node={selectedNode}
          rightOffset={runId ? rightOffset : 0}
          position={panelPosition}
          onClose={() => {
            setSelectedNode(null)
            setPanelPosition(null)
            setNodes((nds) => nds.map((n) => ({ ...n, selected: false })))
          }}
          attempt={selectedStepAttempt}
          dagEdges={visibleDagEdges}
          effectiveNode={selectedInspectNode}
          executionPlanNode={selectedExecutionPlanNode}
          runtimeChildCount={
            runtimeChildCountByParent[selectedNode.id] ?? selectedNode.child_count ?? null
          }
          runtimeNodeStatus={selectedStepAttempt?.status ?? null}
          onDrillInto={pushDrill}
          onNavigateToRun={onNavigateToRun}
          runId={runId}
          runAttemptId={selectedStepAttempt?.id ?? null}
          runRootCodeRef={runRootCodeRef}
          runSourceBranch={runSourceBranch}
          runIsTerminal={runIsTerminal}
          onOpenArtifact={onOpenArtifact}
          runSessionTargetId={runSessionTargetId}
          onOpenSessionSurface={onOpenSessionSurface}
          onOpenAgentSurface={onOpenAgentSurface}
        />
      )}
      <WorkflowDrillOverlay
        stack={drillStack}
        rightOffset={runId ? rightOffset : 0}
        runtimeChildProjections={runInspect?.runtime_child_projections ?? {}}
        runStatus={runStatus}
        heldNodes={heldNodes}
        onReleaseNode={handleReleaseNode}
        onBack={() => setDrillStack((stack) => stack.slice(0, -1))}
        onDrill={pushDrill}
        runId={runId}
        runRootCodeRef={runRootCodeRef}
        runSourceBranch={runSourceBranch}
        runIsTerminal={runIsTerminal}
        onOpenArtifact={onOpenArtifact}
        runSessionTargetId={runSessionTargetId}
        onOpenSessionSurface={onOpenSessionSurface}
        onOpenAgentSurface={onOpenAgentSurface}
      />
    </div>
  )
}
