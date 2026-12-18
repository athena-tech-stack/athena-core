import CanvasEmptyState from '@/components/ui/CanvasEmptyState'
import CanvasBackground from '@/components/ui/CanvasBackground'
import LoadingSpinner from '@athena/frontend/LoadingSpinner'
import { sharedTheme } from '@athena/frontend/tokens.js'
import { presentDagEdges, markerSignature } from './edgePresentation'
import { useMemo, useCallback, useState, useEffect } from 'react'
import {
  ReactFlow,
  Controls,
  MiniMap,
  useNodesState,
  useEdgesState,
  Node,
  Edge,
  MarkerType,
  Panel,
  type ReactFlowInstance,
} from '@xyflow/react'
import '@xyflow/react/dist/style.css'
import dagre from 'dagre'
import WorkflowNode, { type WorkflowNodeData } from './WorkflowNode'
import InputsNode from './InputsNode'
import { deriveNodePresentation } from './nodePresentation'
import OutputsNode from './OutputsNode'
import { INPUTS_NODE_ID, OUTPUTS_NODE_ID } from './nodeKinds'
import { inputsNodeHeight, type SyntheticInput, type SyntheticOutput } from './inputsNodeData'
import { WorkflowDrillOverlay, type DrillPage } from './WorkflowDrillOverlay'
import ConfigPanel from '@/components/panels/ConfigPanel'
import { useAgentAttachmentsOptional } from '@/context/AgentAttachmentContext'
import type { DiscoveryView } from '@/context/DiscoveryContext'
import { FileCode, Eye, Save, AlertTriangle, Workflow } from 'lucide-react'
import {
  attachmentIdFromDiscoverySource,
  buildNodeAttachment,
} from '@/types/attachments'
import type {
  DiscoverySource,
  SurfaceDiscoveredBlock,
  WorkflowGraphNode,
  WorkflowGraphProjection,
} from '@athena/contracts/generated/shared-contracts'
import type { RegistryCounts, RegistryTab } from '@/types'
import {
  formatEffectivePublishedSourceLabel,
  isActiveDiscoverySource,
} from '@/utils/discoverySources'
import {
  discoveryRepoUrlForNode,
  discoverySourceMatchesNode,
  resolveDiscoveryBlockForNode,
} from '@/utils/discoveryMatching'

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

interface EditableDagCanvasProps {
  dagSpec: WorkflowGraphProjection
  onSave?: () => void
  isSaving?: boolean
  onOpenRegistry?: (tab: RegistryTab) => void
  registryCounts?: RegistryCounts
  rightOffset?: number
  blocks: SurfaceDiscoveredBlock[]
  sources: DiscoverySource[]
  workflowSourceId?: string | null
  workflowKey?: string | null
  isDiscoveryLoading: boolean
  discoveryOverride?: DiscoveryView | null
  /** Declared workflow inputs for the synthetic Inputs node (build mode). */
  inputsNodeInputs?: SyntheticInput[]
  /** Declared workflow outputs for the synthetic Outputs node (build mode). */
  outputsNodeOutputs?: SyntheticOutput[]
  /** Opens the canonical run-preparation surface from either workflow interface node. */
  onRunPipeline?: () => void
}

type NodeDiscoveryState = 'active' | 'missing' | 'source_unavailable'

interface NodeDiscoveryInfo {
  state?: NodeDiscoveryState
  message: string | null
  canAttach: boolean
  unavailableSourceKey?: string | null
  unavailableSourceLabel?: string | null
}

function missingRepoOwnershipMessage(): string {
  return (
    'This node is missing repo ownership metadata in the saved workflow definition. '
    + 'Publish the current repo discovery to reconcile it.'
  )
}

function missingFromDiscoveryMessage(node: WorkflowGraphNode): string {
  const repoUrl = discoveryRepoUrlForNode(node)
  const selector = node.authored_code_selector
  if (selector) {
    const revision = 'branch_name' in selector
      ? `branch "${selector.branch_name}"`
      : `commit "${selector.commit_sha}"`
    return `This external call is not present in active discovery for "${repoUrl}" at ${revision}.`
  }
  if (repoUrl) {
    return (
      `This node is not present in active discovery for "${repoUrl}" in the current `
      + 'selected surface. It may have been renamed, deleted, or moved.'
    )
  }
  return (
    'This node is not present in active discovery for the current selected surface. '
    + 'It may have been renamed, deleted, or moved.'
  )
}

function ambiguousDiscoveryMessage(node: WorkflowGraphNode): string {
  const repoUrl = discoveryRepoUrlForNode(node)
  return repoUrl
    ? `This node matches multiple attachment sources for "${repoUrl}". Select an exact source before editing.`
    : 'This node matches multiple attachment sources. Select an exact source before editing.'
}

function sourceUnavailableLabel(source: DiscoverySource): string {
  return source.repo_url ?? source.workspace_name ?? source.source_id
}

function sourceUnavailableMessage(source: DiscoverySource): string {
  if (source.availability === 'effective_published') {
    return (
      `Attachment source "${sourceUnavailableLabel(source)}" is unavailable; showing the `
      + `${formatEffectivePublishedSourceLabel(source.source_kind)} for inspection and run preview.`
    )
  }
  return (
    `Attachment source "${sourceUnavailableLabel(source)}" is `
    + `${source.availability_label}, so this node is outside `
    + 'active discovery for the current selected surface.'
  )
}

const nodeTypes = {
  workflow: WorkflowNode,
  inputs: InputsNode,
  outputs: OutputsNode,
}

export default function EditableDagCanvas({
  dagSpec,
  onSave,
  isSaving = false,
  onOpenRegistry,
  registryCounts,
  rightOffset = 0,
  blocks,
  sources,
  workflowSourceId = null,
  workflowKey = null,
  isDiscoveryLoading,
  discoveryOverride = null,
  inputsNodeInputs = [],
  outputsNodeOutputs = [],
  onRunPipeline,
}: EditableDagCanvasProps) {
  const [isViewReady, setIsViewReady] = useState(false)
  const [selectedNode, setSelectedNode] = useState<WorkflowGraphNode | null>(null)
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
  const registryButtonDisabled = useCallback(
    (count: number) => isDiscoveryLoading || count === 0,
    [isDiscoveryLoading],
  )

  // Attachments context (optional - canvas can work without provider)
  const attachmentsContext = useAgentAttachmentsOptional()
  const canAttach = attachmentsContext?.canAttach ?? false
  const addAttachment = attachmentsContext?.addAttachment
  const removeAttachment = attachmentsContext?.removeAttachment
  const isAttached = attachmentsContext?.isAttached
  const nodeAttachmentFor = useCallback((node: WorkflowGraphNode) => {
    const attachmentId = workflowSourceId
      ? attachmentIdFromDiscoverySource(workflowSourceId)
      : null
    return attachmentId && workflowKey
      ? buildNodeAttachment(node, { attachmentId, workflowKey })
      : null
  }, [workflowKey, workflowSourceId])

  const sourcesByRepoUrl = useMemo(() => {
    const map = new Map<string, DiscoverySource[]>()
    sources.forEach((source) => {
      const repoUrl = source.repo_url?.trim()
      if (!repoUrl) return
      const repoSources = map.get(repoUrl) ?? []
      repoSources.push(source)
      map.set(repoUrl, repoSources)
    })
    return map
  }, [sources])
  const sourceById = useMemo(() => {
    const map = new Map<string, DiscoverySource>()
    sources.forEach((source) => {
      map.set(source.source_id, source)
    })
    return map
  }, [sources])

  const blockResolutionForNode = useCallback(
    (node: WorkflowGraphNode) => {
      if (node.role === 'expander') {
        return { block: null, ambiguous: false }
      }
      return resolveDiscoveryBlockForNode(
        node,
        blocks,
        sourceById,
        workflowSourceId,
      )
    },
    [blocks, sourceById, workflowSourceId],
  )

  const discoveryByNodeId = useMemo<Record<string, NodeDiscoveryInfo>>(() => {
    if (isDiscoveryLoading) {
      return Object.fromEntries(
        dagNodes.map((node) => [node.id, { message: null, canAttach: false }]),
      )
    }

    return Object.fromEntries(
      dagNodes.map((node) => {
        if (node.role === 'expander') {
          return [node.id, { message: null, canAttach: false }]
        }
        const blockResolution = blockResolutionForNode(node)
        if (blockResolution.ambiguous) {
          return [
            node.id,
            {
              state: 'missing',
              message: ambiguousDiscoveryMessage(node),
              canAttach: false,
            },
          ]
        }
        const activeBlock = blockResolution.block
        if (activeBlock) {
          const source = sourceById.get(activeBlock.source_id)
          if (source?.availability === 'effective_published') {
            return [
              node.id,
              {
                state: 'source_unavailable',
                message: sourceUnavailableMessage(source),
                canAttach: false,
                unavailableSourceKey: source.source_id,
                unavailableSourceLabel: sourceUnavailableLabel(source),
              },
            ]
          }
          return [node.id, { state: 'active', message: null, canAttach: true }]
        }

        const repoUrl = discoveryRepoUrlForNode(node)
        if (!repoUrl) {
          return [
            node.id,
            {
              state: 'missing',
              message: missingRepoOwnershipMessage(),
              canAttach: false,
            },
          ]
        }

        const preferredSource = workflowSourceId
          ? sourceById.get(workflowSourceId) ?? null
          : null
        const preferredSourceOwnsRepo = !node.authored_code_selector
          && preferredSource?.repo_url?.trim() === repoUrl
        const repoSources = preferredSourceOwnsRepo
          ? [preferredSource]
          : (sourcesByRepoUrl.get(repoUrl) ?? []).filter((source) => discoverySourceMatchesNode(node, source))
        const source = repoSources.length === 1 ? repoSources[0] : null
        if (source && !isActiveDiscoverySource(source)) {
          return [
            node.id,
            {
              state: 'source_unavailable',
              message: sourceUnavailableMessage(source),
              canAttach: false,
              unavailableSourceKey: source.source_id,
              unavailableSourceLabel: sourceUnavailableLabel(source),
            },
          ]
        }

        return [
          node.id,
          {
            state: 'missing',
            message: missingFromDiscoveryMessage(node),
            canAttach: false,
          },
        ]
      }),
    )
  }, [
    blockResolutionForNode,
    dagNodes,
    isDiscoveryLoading,
    sourceById,
    sourcesByRepoUrl,
    workflowSourceId,
  ])

  const unresolvedCount = useMemo(() => (
    Object.values(discoveryByNodeId).filter((entry) => entry.state === 'missing').length
  ), [discoveryByNodeId])

  const unavailableSources = useMemo(() => {
    const entries = new Map<string, string>()
    Object.values(discoveryByNodeId).forEach((entry) => {
      if (entry.state !== 'source_unavailable') return
      const key = entry.unavailableSourceKey ?? entry.unavailableSourceLabel
      const label = entry.unavailableSourceLabel
      if (!key || !label || entries.has(key)) return
      entries.set(key, label)
    })
    return [...entries.values()]
  }, [discoveryByNodeId])

  // Convert DAG spec to React Flow nodes with dagre layout
  const initialNodes: Node[] = useMemo(() => {
    // Create nodes with placeholder positions
    const rawNodes: Node[] = dagNodes.map((node) => {
      const discovery = discoveryByNodeId[node.id]
      const nodeAttachment = nodeAttachmentFor(node)
      return {
        id: node.id,
        type: 'workflow',
        position: { x: 0, y: 0 }, // Will be set by dagre
        data: {
          label: node.label ?? node.id,
          filePath: node.file_path ?? '',
          kind: node.kind,
          visualKind: node.visual_kind ?? null,
          role: node.role,
          childCount: node.child_count ?? null,
          execution: deriveNodePresentation(),
          isAttached: nodeAttachment ? isAttached?.(nodeAttachment) ?? false : false,
          discoveryState: discovery?.state,
          discoveryMessage: discovery?.message,
          canAttach: discovery?.canAttach ?? false,
        },
      }
    })

    // Prepend the synthetic Inputs node when the workflow declares inputs.
    if (inputsNodeInputs.length > 0) {
      rawNodes.unshift({
        id: INPUTS_NODE_ID,
        type: 'inputs',
        position: { x: 0, y: 0 },
        data: {
          mode: 'build',
          inputs: inputsNodeInputs,
          layoutHeight: inputsNodeHeight(inputsNodeInputs.length),
        },
      })
    }

    // Append the synthetic Outputs node when the workflow declares outputs.
    if (outputsNodeOutputs.length > 0) {
      rawNodes.push({
        id: OUTPUTS_NODE_ID,
        type: 'outputs',
        position: { x: 0, y: 0 },
        data: {
          mode: 'build',
          outputs: outputsNodeOutputs,
          layoutHeight: inputsNodeHeight(outputsNodeOutputs.length),
        },
      })
    }

    // Create edges for layout calculation.
    const rawEdges: Edge[] = dagEdges.map((edge, index) => ({
      id: `e-${index}`,
      source: edge.from_node,
      target: edge.to_node,
    }))

    // Apply dagre layout
    return getLayoutedElements(rawNodes, rawEdges)
  }, [dagEdges, dagNodes, discoveryByNodeId, isAttached, inputsNodeInputs, nodeAttachmentFor, outputsNodeOutputs])

  // Convert DAG spec to React Flow edges
  // Note: We don't use sourceHandle/targetHandle since WorkflowNode has single invisible handles
  const initialEdges: Edge[] = useMemo(() => {
    return dagEdges.map((edge, index) => ({
      id: `e-${index}`,
      source: edge.from_node,
      target: edge.to_node,
      markerEnd: {
        type: MarkerType.ArrowClosed,
        width: 16,
        height: 16,
        color: sharedTheme.colors.athena[500],
      },
    }))
  }, [dagEdges])

  const [nodes, setNodes, onNodesChange] = useNodesState(initialNodes)
  const [edges, setEdges, onEdgesChange] = useEdgesState(initialEdges)
  const renderedEdges = useMemo(() => presentDagEdges(edges), [edges])


  // Preserve React Flow positions and measurements on data-only updates.
  // Structural changes may replace nodes.
  useEffect(() => {
    setNodes((prev) => {
      if (prev.length !== initialNodes.length) return initialNodes

      let anyChanged = false
      const updated = prev.map((prevNode, index) => {
        const nextNode = initialNodes[index]
        if (!nextNode || prevNode.id !== nextNode.id) {
          anyChanged = true
          return nextNode ?? prevNode
        }

        // Synthetic Inputs node is static — never diffed as a block.
        if (nextNode.type === 'inputs' || nextNode.type === 'outputs') return prevNode

        const previousData = prevNode.data as unknown as WorkflowNodeData
        const nextData = nextNode.data as unknown as WorkflowNodeData
        if (
          previousData.label === nextData.label
          && previousData.filePath === nextData.filePath
          && previousData.execution.status === nextData.execution.status
          && previousData.isAttached === nextData.isAttached
          && previousData.discoveryState === nextData.discoveryState
          && previousData.discoveryMessage === nextData.discoveryMessage
          && previousData.canAttach === nextData.canAttach
        ) {
          return prevNode
        }

        anyChanged = true
        return { ...prevNode, data: nextNode.data }
      })

      return anyChanged ? updated : prev
    })
  }, [initialNodes, setNodes])

  // Preserve React Flow edge instances whenever the topology and marker match.
  useEffect(() => {
    setEdges((prev) => {
      if (prev.length !== initialEdges.length) return initialEdges

      let anyChanged = false
      const updated = prev.map((prevEdge, index) => {
        const nextEdge = initialEdges[index]
        if (
          !nextEdge
          || prevEdge.id !== nextEdge.id
          || prevEdge.source !== nextEdge.source
          || prevEdge.target !== nextEdge.target
        ) {
          anyChanged = true
          return nextEdge ?? prevEdge
        }

        if (markerSignature(prevEdge.markerEnd) === markerSignature(nextEdge.markerEnd)) {
          return prevEdge
        }

        anyChanged = true
        return { ...prevEdge, markerEnd: nextEdge.markerEnd }
      })

      return anyChanged ? updated : prev
    })
  }, [initialEdges, setEdges])

  // Re-trigger fitView after initialization to handle cases where the container
  // dimensions aren't available during initial mount (e.g., after conditional
  // rendering swap).
  const handleInit = useCallback((instance: ReactFlowInstance) => {
    requestAnimationFrame(() => {
      requestAnimationFrame(() => {
        instance.fitView({ padding: 0.3, maxZoom: 1 })
        setIsViewReady(true)
      })
    })
  }, [])

  const onNodeClick = useCallback(
    (event: React.MouseEvent, node: Node) => {
      if (node.id === INPUTS_NODE_ID || node.id === OUTPUTS_NODE_ID) {
        event.stopPropagation()
        onRunPipeline?.()
        return
      }

      const dagNode = dagNodes.find((candidate) => candidate.id === node.id)
      if (!dagNode) return
      const nodeAttachment = nodeAttachmentFor(dagNode)

      const nodeData = node.data as Record<string, unknown>
      const discoveryState = nodeData.discoveryState as NodeDiscoveryState | undefined
      if (discoveryState === 'missing') return

      // Shift+Click: toggle attach to agent without opening ConfigPanel or selecting
      if (
        event.shiftKey
        && addAttachment
        && canAttach
        && discoveryState === 'active'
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
    },
    [
      addAttachment,
      canAttach,
      dagNodes,
      isAttached,
      nodeAttachmentFor,
      onRunPipeline,
      removeAttachment,
    ]
  )

  // Click on empty canvas area to deselect
  const onPaneClick = useCallback(() => {
    setSelectedNode(null)
    setPanelPosition(null)
    // Deselect all nodes in React Flow
    setNodes((nds) => nds.map((n) => ({ ...n, selected: false })))
  }, [setNodes])

  return (
    <div className="w-full h-full bg-bg relative" style={{ opacity: isViewReady ? 1 : 0 }}>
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
        nodesDraggable
        nodesConnectable={false}
        elementsSelectable
      >
        <CanvasBackground />
        {!isDiscoveryLoading && nodes.length === 0 && (
          <CanvasEmptyState overlay icon={Workflow}
            title={workflowKey ? 'No nodes yet' : 'No workflows yet'}
            description={workflowKey
              ? 'Nodes will appear here when you start building this workflow.'
              : 'Workflows will appear here when you start building.'}
          />
        )}
        {nodes.length > 0 && (
          <>
            <Controls />
            <MiniMap
              nodeColor={() => sharedTheme.colors.fg.subtle}
              maskColor="rgba(13, 13, 15, 0.9)"
              pannable
              zoomable
              className="agent-panel-motion"
              style={{ right: rightOffset + 10 }}
            />
          </>
        )}

        {/* Toolbar Panel */}
        <Panel position="top-left" className="flex gap-2">
          {onOpenRegistry && (
            <>
              <button
                onClick={() => onOpenRegistry('workflows')}
                disabled={registryButtonDisabled(registryCounts?.workflows ?? 0)}
                className={`btn-ghost btn-sm ${registryButtonDisabled(registryCounts?.workflows ?? 0) ? 'text-fg-subtle opacity-50 cursor-default' : 'text-fg-muted hover:text-athena-400'}`}
              >
                <Workflow className={`w-3.5 h-3.5 ${registryButtonDisabled(registryCounts?.workflows ?? 0) ? 'text-athena-500/30' : 'text-athena-500/60'}`} />
                {registryCounts?.workflows ?? 0} Workflows
              </button>
              <button
                onClick={() => onOpenRegistry('blocks')}
                disabled={registryButtonDisabled(registryCounts?.blocks ?? blocks.length)}
                className={`btn-ghost btn-sm ${registryButtonDisabled(registryCounts?.blocks ?? blocks.length) ? 'text-fg-subtle opacity-50 cursor-default' : 'text-fg-muted hover:text-emerald-400'}`}
              >
                <FileCode className={`w-3.5 h-3.5 ${registryButtonDisabled(registryCounts?.blocks ?? blocks.length) ? 'text-emerald-500/30' : 'text-emerald-400/70'}`} />
                {registryCounts?.blocks ?? 0} Blocks
              </button>
              <button
                onClick={() => onOpenRegistry('inspectors')}
                disabled={registryButtonDisabled(registryCounts?.inspectors ?? 0)}
                className={`btn-ghost btn-sm ${registryButtonDisabled(registryCounts?.inspectors ?? 0) ? 'text-fg-subtle opacity-50 cursor-default' : 'text-fg-muted hover:text-purple-400'}`}
              >
                <Eye className={`w-3.5 h-3.5 ${registryButtonDisabled(registryCounts?.inspectors ?? 0) ? 'text-purple-500/30' : 'text-purple-500/60'}`} />
                {registryCounts?.inspectors ?? 0} Inspectors
              </button>
            </>
          )}
          {unresolvedCount > 0 && (
            <span
              className="flex items-center gap-1 text-xs text-amber-400/80 px-2 py-1"
              title={`${unresolvedCount} node(s) are outside active discovery for the current selected surface`}
            >
              <AlertTriangle className="w-3 h-3" />
              {unresolvedCount} unresolved
            </span>
          )}
          {unavailableSources.length > 0 && (
            <span
              className="flex items-center gap-1 text-xs text-orange-300/90 px-2 py-1"
              title={`Unavailable repos in current discovery context:\n${unavailableSources.join('\n')}`}
            >
              <AlertTriangle className="w-3 h-3" />
              {unavailableSources.length} repo{unavailableSources.length === 1 ? '' : 's'} unavailable
            </span>
          )}
          {onSave && (
            <button
              onClick={onSave}
              disabled={isSaving}
              aria-busy={isSaving}
              className="btn-secondary btn-sm"
            >
              {isSaving ? <LoadingSpinner label="Saving workflow" decorative /> : <Save className="w-4 h-4" />}
              {isSaving ? 'Saving...' : 'Save'}
            </button>
          )}
        </Panel>
      </ReactFlow>

      {/* Config Panel for selected node */}
      {selectedNode && (
        <ConfigPanel
          node={selectedNode}
          sourceId={workflowSourceId}
          discoveryOverride={discoveryOverride}
          position={panelPosition}
          onClose={() => {
            setSelectedNode(null)
            setPanelPosition(null)
            setNodes((nds) => nds.map((n) => ({ ...n, selected: false })))
          }}
          dagEdges={dagEdges}
          onDrillInto={pushDrill}
        />
      )}

      <WorkflowDrillOverlay
        stack={drillStack}
        onBack={() => setDrillStack((stack) => stack.slice(0, -1))}
        onDrill={pushDrill}
      />
          </div>
  )
}
