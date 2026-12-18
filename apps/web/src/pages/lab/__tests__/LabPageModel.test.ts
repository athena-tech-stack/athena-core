import { describe, expect, it, vi } from 'vitest'

import type { SessionSummary } from '@/types'
import {
  resolveRecentRunsHeading,
  SessionDemandPreparationCoordinator,
  sessionPreparationFingerprint,
  sessionPreparationIdentity,
} from '../LabPageModel'

const activeSession: SessionSummary = {
  id: 'session-1',
  title: 'Research lane',
  created_by_user_id: 'user-1',
  status: 'idle',
  authoring_compute_pool_id: null,
  authoring_pool_version: 0,
  pending_directive_count: 0,
  open_transcript_id: null,
  active_runtime: null,
  created_at: '2026-03-11T00:00:00Z',
  last_activity: '2026-03-11T00:00:00Z',
}

describe('resolveRecentRunsHeading', () => {
  it('names the active peer session', () => {
    expect(resolveRecentRunsHeading(activeSession)).toEqual({
      title: 'Recent Research lane Runs',
      sessionTitle: 'Research lane',
    })
  })

  it('uses a neutral title with no active session', () => {
    expect(resolveRecentRunsHeading(null)).toEqual({
      title: 'Recent Runs',
      sessionTitle: null,
    })
  })
})

describe('SessionDemandPreparationCoordinator', () => {
  it('automatically prepares a caller with an empty attachment collection', async () => {
    const coordinator = new SessionDemandPreparationCoordinator()
    const persist = vi.fn().mockResolvedValue([])
    const emptyFingerprint = sessionPreparationFingerprint(null, [], [], [])

    expect(coordinator.prepare('principal-lab-session', emptyFingerprint, persist)).toBe(true)
    await new Promise((resolve) => setTimeout(resolve, 0))

    expect(persist).toHaveBeenCalledTimes(1)
    expect(emptyFingerprint).toBe(JSON.stringify({
      authoringPolicy: {
        computePoolId: null,
        version: 0,
        selectedPoolVisible: true,
      },
      attachmentDemand: [],
      connectedEndpoints: [],
    }))
  })

  it('deduplicates one fingerprint and prepares once for a meaningful new fingerprint', async () => {
    const coordinator = new SessionDemandPreparationCoordinator()
    let resolvePersist!: (result: unknown) => void
    const persist = vi.fn(() => new Promise<unknown>((resolve) => {
      resolvePersist = resolve
    }))

    expect(coordinator.prepare('identity-1', 'fingerprint-1', persist)).toBe(true)
    expect(coordinator.prepare('identity-1', 'fingerprint-1', persist)).toBe(false)
    expect(persist).toHaveBeenCalledTimes(1)

    resolvePersist([])
    await new Promise((resolve) => setTimeout(resolve, 0))

    expect(coordinator.prepare('identity-1', 'fingerprint-2', persist)).toBe(true)
    expect(persist).toHaveBeenCalledTimes(2)
  })

  it('waits for new connectivity after a request failure', async () => {
    const coordinator = new SessionDemandPreparationCoordinator()
    const persist = vi.fn()
      .mockRejectedValueOnce(new Error('request failed before durable demand'))
      .mockResolvedValueOnce([])

    expect(coordinator.prepare('identity-1', 'fingerprint-1', persist)).toBe(true)
    await new Promise((resolve) => setTimeout(resolve, 0))

    expect(coordinator.prepare('identity-1', 'fingerprint-1', persist)).toBe(false)
    expect(coordinator.prepare('identity-1', 'fingerprint-2', persist)).toBe(true)
    expect(persist).toHaveBeenCalledTimes(2)
  })

  it.each([
    [{ state: 'pending_initialization', run_block_reason: null }],
    [{ state: 'host_unavailable', run_block_reason: 'host_unavailable' }],
    [{ state: 'error', run_block_reason: null }],
    [{ state: 'ready', run_block_reason: 'initialization_failed' }],
  ])('retries an unsettled result once for a new fingerprint', async (result) => {
    const coordinator = new SessionDemandPreparationCoordinator()
    const persist = vi.fn().mockResolvedValue(result)

    expect(coordinator.prepare('identity-1', 'fingerprint-1', persist)).toBe(true)
    await new Promise((resolve) => setTimeout(resolve, 0))

    expect(coordinator.prepare('identity-1', 'fingerprint-1', persist)).toBe(false)
    expect(coordinator.prepare('identity-1', 'fingerprint-2', persist)).toBe(true)
    await new Promise((resolve) => setTimeout(resolve, 0))
    expect(coordinator.prepare('identity-1', 'fingerprint-2', persist)).toBe(false)
    expect(persist).toHaveBeenCalledTimes(2)
  })

  it('queues the latest fingerprint while preparation is in flight even if the first settles', async () => {
    const coordinator = new SessionDemandPreparationCoordinator()
    let resolveFirst!: (result: unknown) => void
    const persist = vi.fn()
      .mockImplementationOnce(() => new Promise<unknown>((resolve) => {
        resolveFirst = resolve
      }))
      .mockResolvedValueOnce([])

    expect(coordinator.prepare('identity-1', 'fingerprint-1', persist)).toBe(true)
    expect(coordinator.prepare('identity-1', 'fingerprint-2', persist)).toBe(false)

    resolveFirst([])
    await new Promise((resolve) => setTimeout(resolve, 0))

    expect(persist).toHaveBeenCalledTimes(2)
  })

  it('allows an explicit retry to bypass a completed fingerprint', async () => {
    const coordinator = new SessionDemandPreparationCoordinator()
    const persist = vi.fn().mockResolvedValue([])

    expect(coordinator.prepare('identity-1', 'fingerprint-1', persist)).toBe(true)
    await new Promise((resolve) => setTimeout(resolve, 0))

    expect(coordinator.retry('identity-1', 'fingerprint-1', persist)).toBe(true)
    expect(persist).toHaveBeenCalledTimes(2)
  })
})

describe('sessionPreparationIdentity', () => {
  const principalCacheKey = '10000000-0000-4000-8000-000000000001'

  it('binds preparation to the authenticated principal, lab, and active session', () => {
    const first = sessionPreparationIdentity({
      principalCacheKey,
      canManageSessions: true,
      labId: 'lab-1',
      sessionId: 'session-1',
    })
    const secondPrincipal = sessionPreparationIdentity({
      principalCacheKey: '20000000-0000-4000-8000-000000000002',
      canManageSessions: true,
      labId: 'lab-1',
      sessionId: 'session-1',
    })

    expect(first).not.toBeNull()
    expect(secondPrincipal).not.toBe(first)
  })

  it('fails closed without authentication, permission, or a nonempty session', () => {
    expect(sessionPreparationIdentity({
      principalCacheKey: null,
      canManageSessions: true,
      labId: 'lab-1',
      sessionId: 'session-1',
    })).toBeNull()
    expect(sessionPreparationIdentity({
      principalCacheKey,
      canManageSessions: false,
      labId: 'lab-1',
      sessionId: 'session-1',
    })).toBeNull()
    expect(sessionPreparationIdentity({
      principalCacheKey,
      canManageSessions: true,
      labId: 'lab-1',
      sessionId: '  ',
    })).toBeNull()
  })
})

describe('sessionPreparationFingerprint', () => {
  it('changes only for relevant workspace membership or connected endpoint generations', () => {
    const session = {
      authoring_compute_pool_id: null,
      authoring_pool_version: 0,
    }
    const attachments = [
      {
        attachment_id: 'attachment-1',
        workspace_id: 'workspace-1',
        version: 3,
        head_sha: 'head-a',
        is_dirty: false,
      },
      {
        attachment_id: 'attachment-2',
        workspace_id: 'workspace-1',
        version: 7,
        head_sha: 'head-b',
        is_dirty: true,
      },
    ]
    const workspaces = [
      {
        id: 'workspace-1',
        connected_daemons: [{
          compute_endpoint_id: 'endpoint-1',
          compute_pool_id: 'pool-1',
          connection_generation: 7,
        }],
        last_seen_at: 'first-heartbeat',
      },
      {
        id: 'workspace-unrelated',
        connected_daemons: [{
          compute_endpoint_id: 'endpoint-2',
          compute_pool_id: 'pool-1',
          connection_generation: 3,
        }],
        last_seen_at: 'first-heartbeat',
      },
    ]
    const pools = [{ id: 'pool-1', heartbeat: 'first-heartbeat' }]

    const initial = sessionPreparationFingerprint(
      session,
      attachments,
      workspaces,
      pools,
    )
    const observationChurn = sessionPreparationFingerprint(
      session,
      [
        {
          attachment_id: 'attachment-1',
          workspace_id: 'workspace-1',
          version: 3,
          head_sha: 'head-c',
          is_dirty: true,
        },
        {
          attachment_id: 'attachment-2',
          workspace_id: 'workspace-1',
          version: 7,
          head_sha: 'head-d',
          is_dirty: false,
        },
      ],
      [
        {
          ...workspaces[0],
          last_seen_at: 'later-heartbeat',
        },
        {
          id: 'workspace-unrelated',
          connected_daemons: [],
          last_seen_at: 'later-heartbeat',
        },
      ],
      [{ id: 'pool-1', heartbeat: 'later-heartbeat' }],
    )
    const relevantReconnect = sessionPreparationFingerprint(
      session,
      attachments,
      [{
        ...workspaces[0],
        connected_daemons: [{
          compute_endpoint_id: 'endpoint-1',
          compute_pool_id: 'pool-1',
          connection_generation: 8,
        }],
      }],
      pools,
    )
    const retiredPool = sessionPreparationFingerprint(
      session,
      attachments,
      workspaces,
      [],
    )

    expect(observationChurn).toBe(initial)
    expect(relevantReconnect).not.toBe(initial)
    expect(retiredPool).not.toBe(initial)
    expect(JSON.parse(retiredPool).connectedEndpoints).toEqual([])
  })

  it('tracks exact attachment demand and monotonic selection versions', () => {
    const session = {
      authoring_compute_pool_id: null,
      authoring_pool_version: 0,
    }
    const workspaces = [{
      id: 'workspace-1',
      connected_daemons: [],
    }]
    const initial = sessionPreparationFingerprint(
      session,
      [{
        attachment_id: 'attachment-1',
        workspace_id: 'workspace-1',
        version: 1,
      }],
      workspaces,
      [],
    )
    const repeatedWorkspace = sessionPreparationFingerprint(
      session,
      [
        {
          attachment_id: 'attachment-1',
          workspace_id: 'workspace-1',
          version: 1,
        },
        {
          attachment_id: 'attachment-2',
          workspace_id: 'workspace-1',
          version: 1,
        },
      ],
      workspaces,
      [],
    )
    const changedSelection = sessionPreparationFingerprint(
      session,
      [{
        attachment_id: 'attachment-1',
        workspace_id: 'workspace-1',
        version: 2,
      }],
      workspaces,
      [],
    )

    expect(repeatedWorkspace).not.toBe(initial)
    expect(changedSelection).not.toBe(initial)
  })

  it('tracks the exact pool policy and only connectivity inside that pool', () => {
    const attachments = [{
      attachment_id: 'attachment-1',
      workspace_id: 'workspace-1',
      version: 1,
    }]
    const workspaces = [{
      id: 'workspace-1',
      connected_daemons: [
        {
          compute_endpoint_id: 'endpoint-1',
          compute_pool_id: 'pool-1',
          connection_generation: 2,
        },
        {
          compute_endpoint_id: 'endpoint-2',
          compute_pool_id: 'pool-2',
          connection_generation: 4,
        },
      ],
    }]
    const pools = [{ id: 'pool-1' }, { id: 'pool-2' }]
    const selectedPool = {
      authoring_compute_pool_id: 'pool-1',
      authoring_pool_version: 5,
    }

    const initial = sessionPreparationFingerprint(
      selectedPool,
      attachments,
      workspaces,
      pools,
    )
    const unrelatedReconnect = sessionPreparationFingerprint(
      selectedPool,
      attachments,
      [{
        ...workspaces[0],
        connected_daemons: [
          workspaces[0].connected_daemons[0],
          {
            ...workspaces[0].connected_daemons[1],
            connection_generation: 5,
          },
        ],
      }],
      pools,
    )
    const samePoolAfterPolicyRace = sessionPreparationFingerprint(
      {
        ...selectedPool,
        authoring_pool_version: 7,
      },
      attachments,
      workspaces,
      pools,
    )
    const retiredSelection = sessionPreparationFingerprint(
      selectedPool,
      attachments,
      workspaces,
      [{ id: 'pool-2' }],
    )

    expect(unrelatedReconnect).toBe(initial)
    expect(samePoolAfterPolicyRace).not.toBe(initial)
    expect(retiredSelection).not.toBe(initial)
    expect(JSON.parse(retiredSelection)).toMatchObject({
      authoringPolicy: {
        computePoolId: 'pool-1',
        version: 5,
        selectedPoolVisible: false,
      },
      connectedEndpoints: [],
    })
  })
})
