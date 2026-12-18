import { describe, expect, it } from 'vitest'
import { noteCircleRadius, noteEdgeEndpoints } from '../noteCircleGeometry'

describe('note circle connections', () => {
  it.each([0, 2, 8, 12])('ends at the visible dot boundary for degree %i', degree => {
    const radius = noteCircleRadius({ expanded: false, degree })
    expect(radius).toBe(Math.min(10 + degree * 2, 26) / 2)
    const edge = noteEdgeEndpoints({ x: 0, y: 0 }, { x: 60, y: 80 }, radius, radius)!
    expect(Math.hypot(edge.sourceX, edge.sourceY)).toBeCloseTo(radius)
    expect(Math.hypot(edge.targetX - 60, edge.targetY - 80)).toBeCloseTo(radius)
    expect(edge.sourceX * 80 - edge.sourceY * 60).toBeCloseTo(0)
  })

  it('connects an expanded circle to a nearby dot without shortening its radius', () => {
    expect(noteEdgeEndpoints({ x: 0, y: 0 }, { x: 330, y: 0 },
      noteCircleRadius({ expanded: true, degree: 1 }), noteCircleRadius({ expanded: false, degree: 1 }),
    )).toEqual({ sourceX: 220, sourceY: 0, targetX: 324, targetY: 0 })
  })

  it('does not draw reversed or zero-length edges when circles overlap', () => {
    expect(noteEdgeEndpoints({ x: 0, y: 0 }, { x: 10, y: 0 }, 6, 6)).toBeNull()
    expect(noteEdgeEndpoints({ x: 0, y: 0 }, { x: 0, y: 0 }, 6, 6)).toBeNull()
  })
})
