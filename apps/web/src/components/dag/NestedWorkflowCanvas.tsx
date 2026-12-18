import CanvasBackground from '@/components/ui/CanvasBackground'
import { presentDagEdges } from './edgePresentation'
import { useMemo } from 'react'
import {
  ReactFlow,
  Controls,
  Panel,
  Node,
  Edge,
  MarkerType,
} from '@xyflow/react'
import '@xyflow/react/dist/style.css'
import type { CodeRef, DagEdge } from '@athena/contracts/generated/shared-contracts'
import type {
  AnyDagNode,
  HoldInfo,
  RunExecutionPlanNode,
  RunGraphNode,
  RunRuntimeChildProjection,
  RunStatus,
} from '@/types'
import WorkflowNode from './WorkflowNode'
import InputsNode from './InputsNode'
import { deriveNodePresentation } from './nodePresentation'
import { INPUTS_NODE_ID } from './nodeKinds'
import { inputsNodeHeight } from './inputsNodeData'
import { getLayoutedElements } from '@/utils/dagLayout'
import type { DrillPage } from './WorkflowDrillOverlay'

/** A node selected inside the drilled canvas — opened in the full ConfigPanel. */
export interface NestedNodeSelection {
  node: AnyDagNode
  executionPlanNode: RunExecutionPlanNode | null
  /** Undefined for authored static bodies; exact attempt identity for runtime children. */
  runAttemptId?: string
  dagEdges: DagEdge[]
  position: { x: number; y: number } | null
  runtimeChildCount: number | null
  runtimeNodeStatus: string | null
}

const nodeTypes = { workflow: WorkflowNode, inputs: InputsNode }
const MAX_NODES = 40

interface NestedWorkflowCanvasProps {
  page: DrillPage
  runtimeChildProjections?: Record<string, RunRuntimeChildProjection>
  runStatus?: RunStatus
  heldNodes?: Record<string, HoldInfo> | null
  onReleaseNode?: (nodeId: string) => void
  onSelectNode: (selection: NestedNodeSelection) => void
}

export default function NestedWorkflowCanvas({
  page,
  runtimeChildProjections = {},
  runStatus,
  heldNodes,
  onReleaseNode,
  onSelectNode,
}: NestedWorkflowCanvasProps) {
  // Resolve the projection + per-node status / click routing for this page.
  const { projection, runtimeById, graphNodesById } = useMemo(() => {
    const graphNodesById = new Map(
      (page.kind === 'runtime'
        ? (runtimeChildProjections[page.parentNodeId]?.graph?.nodes ?? [])
        : (page.graph.nodes ?? [])
      ).map((node) => [node.id, node] as const),
    )
    if (page.kind === 'runtime') {
      const runtimeProjection = runtimeChildProjections[page.parentNodeId]
      const projection = runtimeProjection?.graph ?? { nodes: [], edges: [] }
      const childrenById = new Map(
        (runtimeProjection?.children ?? []).map((child) => [
          child.node_id,
          {
            nodeId: child.node_id,
            role: child.role,
            status: child.status,
            label: child.label,
            attemptId: child.attempt_id,
            recovery: child.recovery,
            executionNode: child.execution_node,
          },
        ] as const),
      )
      return { projection, runtimeById: childrenById, graphNodesById }
    }
    return { projection: page.graph, runtimeById: null, graphNodesById }
  }, [page, runtimeChildProjections])

  const allNodes = projection.nodes ?? []
  const capped = allNodes.slice(0, MAX_NODES)
  const overflow = allNodes.length - capped.length
  const renderedIds = new Set(capped.map((node) => node.id))

  const scopeInputs = useMemo(() => {
    return (projection.scope_inputs ?? []).map((name) => ({ name }))
  }, [projection.scope_inputs])

  const layouted = useMemo(() => {
    const rawNodes: Node[] = capped.map((node) => ({
      id: node.id,
      type: 'workflow',
      position: { x: 0, y: 0 },
      data: {
        label: node.label ?? node.id,
        filePath: node.file_path ?? '',
        kind: node.kind ?? null,
        visualKind: node.visual_kind ?? null,
        role: node.role ?? null,
        childCount: node.child_count ?? null,
        recovery: runtimeById?.get(node.id)?.recovery,
        nodeId: node.id,
        heldInfo: page.kind === 'runtime' ? heldNodes?.[node.id] : undefined,
        onReleaseNode: page.kind === 'runtime' ? onReleaseNode : undefined,
        execution: deriveNodePresentation({
          status: page.kind === 'runtime' ? runtimeById?.get(node.id)?.status : undefined,
          heldInfo: page.kind === 'runtime' ? heldNodes?.[node.id] : undefined,
          runStatus: page.kind === 'runtime' ? runStatus : undefined,
        }),
      },
    }))
    if (scopeInputs.length > 0) {
      rawNodes.unshift({
        id: INPUTS_NODE_ID,
        type: 'inputs',
        position: { x: 0, y: 0 },
        data: { mode: 'build', inputs: scopeInputs, layoutHeight: inputsNodeHeight(scopeInputs.length) },
      })
    }
    const rawEdges: Edge[] = (projection.edges ?? [])
      .filter((edge) => renderedIds.has(edge.to_node) && (edge.from_node === INPUTS_NODE_ID ? scopeInputs.length > 0 : renderedIds.has(edge.from_node)))
      .map((edge, i) => ({ id: `e-${i}`, source: edge.from_node, target: edge.to_node }))
    // Dagre places disconnected nodes on one horizontal rank. Runtime fan-outs
    // are more useful as a vertical list, so give only the layout engine an
    // ordering chain. These edges are never rendered or treated as dependencies.
    const layoutEdges = page.kind === 'runtime' && rawEdges.length === 0
      ? rawNodes.slice(1).map((node, index) => ({
          id: `layout-stack-${index}`,
          source: rawNodes[index].id,
          target: node.id,
        }))
      : rawEdges
    return getLayoutedElements(rawNodes, layoutEdges)
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [page.kind, projection, runtimeById, scopeInputs, heldNodes, runStatus, onReleaseNode])

  const edges: Edge[] = useMemo(
    () => (projection.edges ?? [])
      .filter((edge) => renderedIds.has(edge.to_node) && (edge.from_node === INPUTS_NODE_ID ? scopeInputs.length > 0 : renderedIds.has(edge.from_node)))
      .map((edge, i) => ({
        id: `e-${i}`,
        source: edge.from_node,
        target: edge.to_node,
        markerEnd: { type: MarkerType.ArrowClosed, width: 16, height: 16, color: '#4A4A55' },
      })),
    // eslint-disable-next-line react-hooks/exhaustive-deps
    [projection.edges, scopeInputs],
  )


  const renderedEdges = useMemo(() => presentDagEdges(edges), [edges])
  const onNodeClick = (event: React.MouseEvent, node: Node) => {
    if (node.id === INPUTS_NODE_ID) return
    const position = { x: event.clientX, y: event.clientY }
    const dagEdges = (projection.edges ?? []) as DagEdge[]

    if (page.kind === 'runtime') {
      const meta = runtimeById?.get(node.id)
      const graphNode = graphNodesById.get(node.id)
      if (!meta) return
      const mat = meta.executionNode
      // Every runtime node — leaf or expander — opens the full ConfigPanel.
      // Its exact attempt identity drives lazy I/O; expanders can also drill
      // deeper through Body → Expand.
      onSelectNode({
        node: {
          id: meta.nodeId,
          label: meta.label,
          block_key: mat.block_key ?? null,
          entrypoint: (mat.entrypoint as string | undefined) ?? null,
          file_path: (mat.file_path as string | undefined) ?? null,
          code_ref: (mat.code_ref as CodeRef | undefined) ?? null,
          role: meta.role,
          kind: meta.role === 'expander' ? (mat.kind as string | undefined) ?? null : 'call',
          visual_kind: graphNode?.visual_kind ?? null,
          child_count: graphNode?.child_count ?? null,
        } as RunGraphNode,
        executionPlanNode: mat,
        runAttemptId: meta.attemptId,
        dagEdges,
        position,
        runtimeChildCount: graphNode?.child_count ?? null,
        runtimeNodeStatus: meta.status,
      })
      return
    }

    const graphNode = graphNodesById?.get(node.id)
    if (!graphNode) return
    // Build view: open the panel for every projected graph node.
    onSelectNode({
      node: graphNode as RunGraphNode,
      executionPlanNode: null,
      dagEdges,
      position,
      runtimeChildCount: null,
      runtimeNodeStatus: null,
    })
  }

  return (
    <ReactFlow
      nodes={layouted}
      edges={renderedEdges}
      onNodeClick={onNodeClick}
      nodeTypes={nodeTypes}
      fitView
      fitViewOptions={{ padding: 0.3, maxZoom: 1 }}
      minZoom={0.1}
      maxZoom={2}
      nodesDraggable={false}
      nodesConnectable={false}
      elementsSelectable={false}
      proOptions={{ hideAttribution: true }}
    >
      <CanvasBackground />
      <Controls showInteractive={false} />
      {overflow > 0 && (
        <Panel position="bottom-center">
          <span className="rounded-full border border-line bg-bg/80 px-3 py-1 text-xs text-fg-muted backdrop-blur-sm">
            Showing {capped.length} of {allNodes.length} nodes
          </span>
        </Panel>
      )}
    </ReactFlow>
  )
}
