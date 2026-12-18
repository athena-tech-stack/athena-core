import type { Edge } from '@xyflow/react'
import { sharedTheme } from '@athena/frontend/tokens.js'

export function presentDagEdges(edges: Edge[]): Edge[] {
  return edges.map((edge) => ({
    ...edge,
    style: {
      ...edge.style,
      stroke: edge.selected ? sharedTheme.colors.athena[500] : sharedTheme.colors.line.DEFAULT,
      strokeWidth: 2,
    },
  }))
}

export function markerSignature(marker: Edge['markerEnd']): string {
  if (!marker) return ''
  if (typeof marker === 'string') return marker
  return [marker.type ?? '', marker.width ?? '', marker.height ?? '', marker.color ?? ''].join(':')
}
