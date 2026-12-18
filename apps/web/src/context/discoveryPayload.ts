import { api } from '@/api/client'
import type {
  SurfaceBlockRegistry,
  SurfaceDiscoveryResponse,
} from '@athena/contracts/generated/shared-contracts'
import type { DiscoveryTarget } from '@/utils/discoveryTargets'

const EMPTY_REGISTRY: SurfaceBlockRegistry = {
  version: '2.0',
  language: 'merged',
  workspace: '',
  blocks: [],
  workflows: [],
}

export function emptyDiscoveryResponse(registryWorkspace: string): SurfaceDiscoveryResponse {
  return {
    sources: [],
    registry: {
      ...EMPTY_REGISTRY,
      workspace: registryWorkspace,
    },
    block_configs: [],
    inspectors: [],
    errors: [],
  }
}

async function loadAttachmentDiscoveryPayload(
  target: Extract<DiscoveryTarget, { kind: 'attachment' }>,
): Promise<SurfaceDiscoveryResponse> {
  return api.get<SurfaceDiscoveryResponse>('/discovery', {
    subject_kind: 'attachment',
    attachment_id: target.attachmentId,
  })
}

async function loadAttachmentCollectionDiscoveryPayload(
  target: Extract<DiscoveryTarget, { kind: 'attachment_collection' }>,
): Promise<SurfaceDiscoveryResponse> {
  if (target.attachmentIds.length === 0) return emptyDiscoveryResponse(target.labId)
  return api.get<SurfaceDiscoveryResponse>('/discovery', {
    subject_kind: 'attachment_collection',
    lab_id: target.labId,
    attachment_ids: target.attachmentIds.join(','),
  })
}

export async function loadDiscoveryPayload(
  target: DiscoveryTarget | null,
): Promise<SurfaceDiscoveryResponse> {
  if (!target) {
    return emptyDiscoveryResponse('')
  }
  if (target.kind === 'attachment') {
    return loadAttachmentDiscoveryPayload(target)
  }
  return loadAttachmentCollectionDiscoveryPayload(target)
}
