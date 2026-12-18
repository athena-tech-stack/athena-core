import dagre from 'dagre'
import type { Node, Edge } from '@xyflow/react'

/** Default canvas node box dimensions used for dagre layout. */
export const NODE_WIDTH = 160
export const NODE_HEIGHT = 40

/**
 * Top-to-bottom dagre layout. Nodes may carry a `data.layoutHeight` hint (used by
 * the taller Inputs/Outputs nodes) so spacing stays correct.
 */
export function getLayoutedElements(nodes: Node[], edges: Edge[]): Node[] {
  const g = new dagre.graphlib.Graph().setDefaultEdgeLabel(() => ({}))
  g.setGraph({ rankdir: 'TB', nodesep: 80, ranksep: 100 })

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
