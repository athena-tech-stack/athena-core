type NoteShape = { expanded: boolean; degree: number; radius?: number }
type Point = { x: number; y: number }

export function noteCircleRadius({ expanded, degree, radius }: NoteShape): number {
  return radius ?? (expanded ? 220 : 5 + Math.min(degree, 8))
}

export function noteNodeSize(shape: NoteShape): number {
  return Math.max(28, noteCircleRadius(shape) * 2)
}

/** Connect the visible circle boundaries; overlapping circles have no exposed edge. */
export function noteEdgeEndpoints(source: Point, target: Point, sourceRadius: number, targetRadius: number) {
  const distance = Math.hypot(target.x - source.x, target.y - source.y)
  if (distance <= sourceRadius + targetRadius) return null
  const dx = (target.x - source.x) / distance
  const dy = (target.y - source.y) / distance
  return {
    sourceX: source.x + dx * sourceRadius,
    sourceY: source.y + dy * sourceRadius,
    targetX: target.x - dx * targetRadius,
    targetY: target.y - dy * targetRadius,
  }
}
