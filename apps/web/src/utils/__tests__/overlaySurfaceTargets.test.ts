import { describe, expect, it } from 'vitest'

import {
  attachmentOverlaySurfaceCollection,
  attachmentOverlaySurfaceTarget,
  matchesOverlaySurfaceDiscoveryTarget,
  overlaySurfaceDiscoveryTarget,
  overlaySurfaceInspectorPath,
  overlaySurfaceInspectorsPath,
  overlaySurfaceTargets,
  resolveAttachmentOverlaySurfaceTarget,
  resolveOverlaySurfaceSelection,
} from '../overlaySurfaceTargets'

describe('overlaySurfaceTargets', () => {
  it('prefers a direct attachment and otherwise preserves an ordered collection', () => {
    expect(resolveOverlaySurfaceSelection({
      labId: 'lab-1',
      attachmentId: 'attachment-1',
      attachmentIds: ['attachment-2'],
    })).toEqual({
      kind: 'attachment',
      labId: 'lab-1',
      attachmentId: 'attachment-1',
    })

    expect(resolveOverlaySurfaceSelection({
      labId: 'lab-1',
      attachmentIds: ['attachment-2', 'attachment-1', 'attachment-2'],
    })).toEqual({
      kind: 'attachment_collection',
      labId: 'lab-1',
      attachmentIds: ['attachment-2', 'attachment-1', 'attachment-2'],
    })

    expect(resolveOverlaySurfaceSelection({ labId: 'lab-1' })).toBeNull()
  })

  it('expands collections in exact order without collapsing duplicates', () => {
    const selection = attachmentOverlaySurfaceCollection('lab-1', [
      'attachment-2',
      'attachment-1',
      'attachment-2',
    ])

    expect(overlaySurfaceTargets(selection)).toEqual([
      { kind: 'attachment', labId: 'lab-1', attachmentId: 'attachment-2' },
      { kind: 'attachment', labId: 'lab-1', attachmentId: 'attachment-1' },
      { kind: 'attachment', labId: 'lab-1', attachmentId: 'attachment-2' },
    ])
  })

  it('derives and matches exact attachment discovery targets', () => {
    const selection = attachmentOverlaySurfaceCollection('lab-1', [
      'attachment-2',
      'attachment-1',
    ])
    expect(overlaySurfaceDiscoveryTarget(selection)).toEqual({
      kind: 'attachment_collection',
      labId: 'lab-1',
      attachmentIds: ['attachment-2', 'attachment-1'],
    })
    expect(matchesOverlaySurfaceDiscoveryTarget({
      kind: 'attachment_collection',
      labId: 'lab-1',
      attachmentIds: ['attachment-2', 'attachment-1'],
    }, selection)).toBe(true)
    expect(matchesOverlaySurfaceDiscoveryTarget({
      kind: 'attachment_collection',
      labId: 'lab-1',
      attachmentIds: ['attachment-1', 'attachment-2'],
    }, selection)).toBe(false)
  })

  it('keeps an empty collection explicit instead of inventing a fallback surface', () => {
    expect(overlaySurfaceDiscoveryTarget(
      attachmentOverlaySurfaceCollection('lab-1', []),
    )).toEqual({
      kind: 'attachment_collection',
      labId: 'lab-1',
      attachmentIds: [],
    })
  })

  it('resolves mutation targets only from attachments in the selection', () => {
    expect(resolveAttachmentOverlaySurfaceTarget(
      attachmentOverlaySurfaceTarget('lab-1', 'attachment-1'),
      'attachment-1',
    )).toEqual({
      kind: 'attachment',
      labId: 'lab-1',
      attachmentId: 'attachment-1',
    })
    expect(resolveAttachmentOverlaySurfaceTarget(
      attachmentOverlaySurfaceCollection('lab-1', ['attachment-2', 'attachment-1']),
      'attachment-2',
    )).toEqual({
      kind: 'attachment',
      labId: 'lab-1',
      attachmentId: 'attachment-2',
    })
    expect(resolveAttachmentOverlaySurfaceTarget(
      attachmentOverlaySurfaceCollection('lab-1', ['attachment-2']),
      'attachment-1',
    )).toBeNull()
  })

  it('builds attachment-only overlay inspector paths', () => {
    const target = attachmentOverlaySurfaceTarget('lab-1', 'attachment-1')
    expect(overlaySurfaceInspectorsPath(target)).toBe(
      '/labs/lab-1/attachments/attachment-1/inspectors',
    )
    expect(overlaySurfaceInspectorPath(target, 'overlay-1')).toBe(
      '/labs/lab-1/attachments/attachment-1/inspectors/overlay-1',
    )
  })
})
