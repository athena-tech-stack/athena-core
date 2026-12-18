import { describe, expect, it } from 'vitest'

import {
  findInspectorMetadata,
  getInspectorCatalogKey,
  inspectorMatchesSource,
} from '@/utils/inspectorSource'
import type { SurfaceInspector } from '@athena/contracts/generated/shared-contracts'

const OTHER_ATTACHMENT_INSPECTOR: SurfaceInspector = {
  name: 'metrics',
  source_id: 'attachment:11111111-1111-1111-1111-111111111111',
  source_kind: 'attachment',
  workspace_id: '11111111-1111-1111-1111-111111111111',
  attachment_id: '11111111-1111-1111-1111-111111111111',
}

const SESSION_INSPECTOR: SurfaceInspector = {
  name: 'metrics',
  source_id: 'attachment:33333333-3333-3333-3333-333333333333',
  source_kind: 'attachment',
  workspace_id: '11111111-1111-1111-1111-111111111111',
  attachment_id: '33333333-3333-3333-3333-333333333333',
}

describe('findInspectorMetadata', () => {
  it('returns the exact source match when package names collide', () => {
    const match = findInspectorMetadata(
      [OTHER_ATTACHMENT_INSPECTOR, SESSION_INSPECTOR],
      'metrics',
      {
        sourceId: 'attachment:33333333-3333-3333-3333-333333333333',
        sourceKind: 'attachment',
        workspaceId: '11111111-1111-1111-1111-111111111111',
        attachmentId: '33333333-3333-3333-3333-333333333333',
      },
    )

    expect(match).toEqual(SESSION_INSPECTOR)
  })

  it('does not fall back to a package-only match when source identity is different', () => {
    const match = findInspectorMetadata(
      [OTHER_ATTACHMENT_INSPECTOR],
      'metrics',
      {
        sourceId: 'attachment:33333333-3333-3333-3333-333333333333',
        sourceKind: 'attachment',
        workspaceId: '11111111-1111-1111-1111-111111111111',
        attachmentId: '33333333-3333-3333-3333-333333333333',
      },
    )

    expect(match).toBeNull()
  })

  it('does not match when source metadata is missing entirely', () => {
    expect(inspectorMatchesSource(OTHER_ATTACHMENT_INSPECTOR, null)).toBe(false)
    expect(findInspectorMetadata([OTHER_ATTACHMENT_INSPECTOR], 'metrics', null)).toBeNull()
  })

  it('builds catalog keys from canonical source identity', () => {
    expect(getInspectorCatalogKey(
      {
        sourceId: 'attachment:11111111-1111-1111-1111-111111111111',
        sourceKind: 'attachment',
        workspaceId: '11111111-1111-1111-1111-111111111111',
        attachmentId: '11111111-1111-1111-1111-111111111111',
      },
      'metrics',
    )).toBe('attachment:11111111-1111-1111-1111-111111111111:metrics')
  })
})
