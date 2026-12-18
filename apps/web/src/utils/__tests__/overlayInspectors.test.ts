import { describe, expect, it } from 'vitest'

import { buildRuntimeOverlayInspectorId } from '@/utils/overlayInspectorId'
import {
  buildAttachableInspectorOptions,
  resolveRuntimeOverlayInspector,
} from '@/utils/overlayInspectors'
import type { DiscoverySource, SurfaceInspector } from '@athena/contracts/generated/shared-contracts'
import type { OverlayInspectorRuntimeRow } from '@/types'

describe('buildAttachableInspectorOptions', () => {
  it('drops inspectors whose discovery source metadata is incomplete', () => {
    const inspectors: SurfaceInspector[] = [
      {
        name: 'metrics',
        source_id: 'attachment:33333333-3333-3333-3333-333333333333',
        source_kind: 'attachment',
        workspace_id: '11111111-1111-1111-1111-111111111111',
      },
    ]
    const sources: DiscoverySource[] = []

    expect(buildAttachableInspectorOptions(inspectors, sources)).toEqual([])
  })

  it('keeps failed discovery packages out of the attachable catalog', () => {
    const sourceId = 'attachment:33333333-3333-3333-3333-333333333333'
    const inspectors: SurfaceInspector[] = [{
      name: 'metrics',
      source_id: sourceId,
      build_status: 'failed',
      build_error: 'src/index.html is invalid',
    }]
    const sources: DiscoverySource[] = [{
      source_id: sourceId,
      source_kind: 'attachment',
      workspace_id: '11111111-1111-1111-1111-111111111111',
      attachment_id: '33333333-3333-3333-3333-333333333333',
    }]

    expect(buildAttachableInspectorOptions(inspectors, sources)).toEqual([])
  })
})

describe('resolveRuntimeOverlayInspector', () => {
  it('keeps canonical runtime source identity while enriching labels from discovery', () => {
    const row: OverlayInspectorRuntimeRow = {
      id: 'runtime-row-3',
      package_name: 'metrics',
      source_id: 'attachment:33333333-3333-3333-3333-333333333333',
      source_kind: 'attachment',
      workspace_id: '11111111-1111-1111-1111-111111111111',
      attachment_id: '33333333-3333-3333-3333-333333333333',
      display_name: 'Metrics Runtime',
      inputs: {},
      created_at: '2026-06-19T00:00:00Z',
      updated_at: null,
    }
    const sources: DiscoverySource[] = [
      {
        source_id: 'attachment:33333333-3333-3333-3333-333333333333',
        source_kind: 'attachment',
        workspace_id: '11111111-1111-1111-1111-111111111111',
        workspace_name: 'Repo A',
        repo_url: 'https://github.com/athena/repo-a.git',
        attachment_id: '33333333-3333-3333-3333-333333333333',
      },
    ]

    const resolved = resolveRuntimeOverlayInspector(row, [], sources)

    expect(resolved.overlayItemId).toBe(buildRuntimeOverlayInspectorId('runtime-row-3'))
    expect(resolved.sourceKind).toBe('attachment')
    expect(resolved.workspaceId).toBe('11111111-1111-1111-1111-111111111111')
    expect(resolved.attachmentId).toBe('33333333-3333-3333-3333-333333333333')
    expect(resolved.workspaceName).toBe('Repo A')
    expect(resolved.repoUrl).toBe('https://github.com/athena/repo-a.git')
    expect(resolved.available).toBe(false)
    expect(resolved.removable).toBe(true)
  })

  it('keeps an attached failed package available for removal and error rendering', () => {
    const sourceId = 'attachment:33333333-3333-3333-3333-333333333333'
    const row: OverlayInspectorRuntimeRow = {
      id: 'runtime-row-4',
      package_name: 'broken',
      source_id: sourceId,
      source_kind: 'attachment',
      workspace_id: '11111111-1111-1111-1111-111111111111',
      attachment_id: '33333333-3333-3333-3333-333333333333',
      display_name: 'Broken chart',
      inputs: {},
      created_at: '2026-06-19T00:00:00Z',
      updated_at: null,
    }
    const sources: DiscoverySource[] = [{
      source_id: sourceId,
      source_kind: 'attachment',
      workspace_id: row.workspace_id,
      attachment_id: row.attachment_id,
    }]
    const inspectors: SurfaceInspector[] = [{
      name: 'broken',
      source_id: sourceId,
      build_status: 'failed',
      build_error: 'missing APP placeholder',
    }]

    const resolved = resolveRuntimeOverlayInspector(row, inspectors, sources)

    expect(resolved.available).toBe(true)
    expect(resolved.removable).toBe(true)
    expect(resolved.buildStatus).toBe('failed')
    expect(resolved.buildError).toBe('missing APP placeholder')
  })
})
