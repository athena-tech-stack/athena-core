import type { SessionSummary } from '@/types'

interface PreparationAttachment {
  attachment_id: string
  workspace_id: string
  version: number
}

interface PreparationSession {
  authoring_compute_pool_id: string | null
  authoring_pool_version: number
}

interface PreparationWorkspace {
  id: string
  connected_daemons: ReadonlyArray<{
    compute_endpoint_id: string
    compute_pool_id: string
    connection_generation: number
  }>
}

interface PreparationComputePool {
  id: string
}

interface PreparationAttempt {
  lastAttemptedFingerprint: string | null
  inFlightFingerprint: string | null
  pending: {
    fingerprint: string
    persist: () => Promise<unknown>
  } | null
}

export function sessionPreparationIdentity({
  principalCacheKey,
  canManageSessions,
  labId,
  sessionId,
}: {
  principalCacheKey: string | null
  canManageSessions: boolean
  labId: string | null | undefined
  sessionId: string | null | undefined
}): string | null {
  const normalizedLabId = labId?.trim()
  const normalizedSessionId = sessionId?.trim()
  if (
    !principalCacheKey
    || !canManageSessions
    || !normalizedLabId
    || !normalizedSessionId
  ) {
    return null
  }
  return JSON.stringify([principalCacheKey, normalizedLabId, normalizedSessionId])
}

/**
 * Captures the active session's exact durable demand plus connectivity that
 * can change its placement. Live observations and unrelated endpoint churn
 * are deliberately excluded, so render refreshes cannot create retry loops.
 */
export function sessionPreparationFingerprint(
  session: PreparationSession | null,
  attachments: ReadonlyArray<PreparationAttachment>,
  workspaces: ReadonlyArray<PreparationWorkspace>,
  computePools: ReadonlyArray<PreparationComputePool>,
): string {
  const selectedPoolId = session?.authoring_compute_pool_id?.trim() || null
  const visiblePoolIds = new Set(
    computePools.map((pool) => pool.id.trim()).filter(Boolean),
  )
  const selectedPoolVisible = selectedPoolId === null || visiblePoolIds.has(selectedPoolId)
  const attachmentDemand = attachments.map((attachment) => ({
    attachmentId: attachment.attachment_id.trim(),
    workspaceId: attachment.workspace_id.trim(),
    selectionVersion: attachment.version,
  }))
  const workspaceIds = [...new Set(
    attachmentDemand
      .map((attachment) => attachment.workspaceId)
      .filter(Boolean),
  )].sort()
  const activeWorkspaceIds = new Set(workspaceIds)

  const connectedEndpoints = new Set<string>()
  for (const workspace of workspaces) {
    const workspaceId = workspace.id.trim()
    if (!activeWorkspaceIds.has(workspaceId)) continue
    for (const daemon of workspace.connected_daemons) {
      const endpointId = daemon.compute_endpoint_id.trim()
      const poolId = daemon.compute_pool_id.trim()
      if (
        endpointId
        && poolId
        && Number.isSafeInteger(daemon.connection_generation)
        && selectedPoolVisible
        && visiblePoolIds.has(poolId)
        && (selectedPoolId === null || selectedPoolId === poolId)
      ) {
        connectedEndpoints.add(
          `${workspaceId}\u0000${poolId}\u0000${endpointId}\u0000${daemon.connection_generation}`,
        )
      }
    }
  }

  return JSON.stringify({
    authoringPolicy: {
      computePoolId: selectedPoolId,
      version: session?.authoring_pool_version ?? 0,
      selectedPoolVisible,
    },
    attachmentDemand,
    connectedEndpoints: [...connectedEndpoints].sort(),
  })
}

export class SessionDemandPreparationCoordinator {
  private readonly attempts = new Map<string, PreparationAttempt>()

  prepare(
    identity: string,
    fingerprint: string,
    persist: () => Promise<unknown>,
  ): boolean {
    return this.start(identity, fingerprint, persist, false)
  }

  retry(
    identity: string,
    fingerprint: string,
    persist: () => Promise<unknown>,
  ): boolean {
    return this.start(identity, fingerprint, persist, true)
  }

  private start(
    identity: string,
    fingerprint: string,
    persist: () => Promise<unknown>,
    force: boolean,
  ): boolean {
    let attempt = this.attempts.get(identity)
    if (!attempt) {
      attempt = {
        lastAttemptedFingerprint: null,
        inFlightFingerprint: null,
        pending: null,
      }
      this.attempts.set(identity, attempt)
    }

    if (attempt.inFlightFingerprint !== null) {
      if (!force) {
        attempt.pending = (
          fingerprint !== attempt.inFlightFingerprint
          && fingerprint !== attempt.lastAttemptedFingerprint
        )
          ? { fingerprint, persist }
          : null
      }
      return false
    }
    if (!force && attempt.lastAttemptedFingerprint === fingerprint) {
      return false
    }

    attempt.lastAttemptedFingerprint = fingerprint
    attempt.inFlightFingerprint = fingerprint
    attempt.pending = null
    void persist()
      .catch(() => undefined)
      .finally(() => {
        attempt.inFlightFingerprint = null
        const pending = attempt.pending
        attempt.pending = null
        if (pending && pending.fingerprint !== attempt.lastAttemptedFingerprint) {
          this.start(identity, pending.fingerprint, pending.persist, false)
        }
      })
    return true
  }
}

export interface RecentRunsHeading {
  title: string
  sessionTitle: string | null
}

export function resolveRecentRunsHeading(
  activeSession: SessionSummary | null,
): RecentRunsHeading {
  if (!activeSession) {
    return { title: 'Recent Runs', sessionTitle: null }
  }

  const sessionTitle = activeSession.title.trim() || 'Session'
  return {
    title: `Recent ${sessionTitle} Runs`,
    sessionTitle,
  }
}
