import type { RunPreviewRequest } from './runRequests'

export type RunListScope = 'session' | 'all'

export interface RunListKeyOptions {
  principalUserId?: string | null
  status?: string
  pageSize?: number
  scope?: RunListScope
  sessionId?: string | null
}

export interface RunEventsKeyOptions {
  eventType?: string
  nodeId?: string
  pageSize?: number
}

export const runKeys = {
  root: () => ['runs'] as const,
  detail: (runId: string) => ['runs', runId] as const,
  inspect: (runId: string) => ['runs', runId, 'inspect'] as const,
  nodeSessions: (runId: string, nodeId: string) => [
    'runs', runId, 'nodes', nodeId, 'sessions',
  ] as const,
  attemptIo: (runId: string, attemptId: string) => [
    'runs', runId, 'attempts', attemptId, 'io',
  ] as const,
  launchSurface: (runId: string) => ['runs', runId, 'launch-surface'] as const,
  debug: (runId: string) => ['runs', runId, 'debug'] as const,
  lists: (labId?: string | null) => ['labs', labId, 'runs'] as const,
  list: (labId: string, options: RunListKeyOptions = {}) => {
    const pageSize = options.pageSize ?? 30
    const scope = options.scope ?? 'all'
    const sessionId = scope === 'session' ? (options.sessionId ?? null) : null

    return [
      'labs',
      labId,
      'runs',
      scope,
      sessionId,
      pageSize,
      options.status,
      options.principalUserId ?? null,
    ] as const
  },
  preview: (request: RunPreviewRequest | null) => ['runs', 'preview', request] as const,
  eventHistoryRoot: (runId: string) => ['runs', runId, 'events', 'history'] as const,
  events: (runId: string, options: RunEventsKeyOptions = {}) => [
    ...runKeys.eventHistoryRoot(runId),
    options.eventType,
    options.nodeId,
    options.pageSize ?? 100,
  ] as const,
  liveEvents: (runId: string) => ['runs', runId, 'events', 'live'] as const,
  latestProgress: (runId: string) => ['runs', runId, 'progress', 'latest'] as const,
  overlay: (runId: string) => ['runs', runId, 'overlay'] as const,
  gateInspect: (runId: string, gateId: string) =>
    ['runs', runId, 'overlay', 'gates', gateId, 'inspect'] as const,
  gateFirings: (runId: string, gateId: string, pageSize: number) =>
    ['runs', runId, 'overlay', 'gates', gateId, 'firings', { pageSize }] as const,
  isDetailKey: (queryKey: readonly unknown[]) =>
    queryKey.length === 2 && queryKey[0] === 'runs' && typeof queryKey[1] === 'string',
  isInspectKey: (queryKey: readonly unknown[]) =>
    queryKey.length === 3
    && queryKey[0] === 'runs'
    && typeof queryKey[1] === 'string'
    && queryKey[2] === 'inspect',
  isListKey: (queryKey: readonly unknown[], labId?: string) =>
    queryKey.length >= 3
    && queryKey[0] === 'labs'
    && (labId === undefined || queryKey[1] === labId)
    && queryKey[2] === 'runs',
  previewLabId: (queryKey: readonly unknown[]) => {
    if (
      queryKey.length < 3
      || queryKey[0] !== 'runs'
      || queryKey[1] !== 'preview'
    ) {
      return null
    }
    const request = queryKey[2]
    if (!request || typeof request !== 'object') return null
    const labId = (request as { lab_id?: unknown }).lab_id
    return typeof labId === 'string' ? labId : null
  },
}

export const inspectorSessionKeys = {
  session: (authority: number, bindingId: string | null | undefined, attachmentId: string | null,
    packageName: string, runIds: string[]) =>
    ['inspector-session', authority, bindingId, attachmentId, packageName, runIds] as const,
  includesRun: (key: readonly unknown[], runIds: ReadonlySet<string>) =>
    key[0] === 'inspector-session' && Array.isArray(key[5]) && key[5].some(id => runIds.has(id)),
}

export const workspaceKeys = {
  root: () => ['workspaces'] as const,
  list: (labId: string) => ['workspaces', labId] as const,
}

export const overlayKeys = {
  attachmentInspectors: (labId: string, attachmentId: string | null) => [
    'labs',
    labId,
    'overlay-surfaces',
    'attachment',
    attachmentId,
    'inspectors',
  ] as const,
}

export const computeKeys = {
  summary: (labId: string) => ['labs', labId, 'compute-summary'] as const,
  pools: (labId: string) => ['labs', labId, 'compute-pools'] as const,
  retirementReadiness: (labId: string, poolId: string | null) => [
    'labs', labId, 'compute-pools', poolId, 'retirement-readiness',
  ] as const,
  identities: (labId: string) => ['labs', labId, 'compute-identities'] as const,
  runProfiles: (labId: string) => ['labs', labId, 'run-profiles'] as const,
  runProfile: (labId: string, profileId: string | null) => [
    'labs', labId, 'run-profiles', profileId,
  ] as const,
}

export const artifactKeys = {
  root: () => ['artifacts'] as const,
  forRun: (runId: string) => ['artifacts', runId] as const,
  list: (runId: string, labId: string) => ['artifacts', runId, labId] as const,
  explorer: (runId: string, labId: string) => ['artifacts', runId, labId, 'explorer'] as const,
  detail: (artifactId: string) => ['artifacts', artifactId] as const,
  lineage: (artifactId: string) => ['artifacts', artifactId, 'lineage'] as const,
}

export const teamAccessKeys = {
  root: (teamId: string) => ['teams', teamId] as const,
  modelCatalogRoot: (teamId: string) => ['teams', teamId, 'model-catalog'] as const,
  modelCatalog: (teamId: string, includeUnavailable = false) => [
    ...teamAccessKeys.modelCatalogRoot(teamId),
    { includeUnavailable },
  ] as const,
  inferenceConnections: (teamId: string) => [
    'teams',
    teamId,
    'inference-connections',
  ] as const,
}

export const labModelRouteKeys = {
  root: (labId: string) => ['labs', labId, 'model-routes'] as const,
  list: (labId: string, includeUnavailable = false) => [
    ...labModelRouteKeys.root(labId),
    { includeUnavailable },
  ] as const,
}

export const usageKeys = {
  teamUsage: (teamId: string, days: number) => ['teams', teamId, 'usage', days] as const,
  teamStorageSummary: (teamId: string) => ['teams', teamId, 'usage', 'storage'] as const,
  teamStorageBreakdown: (teamId: string) =>
    ['teams', teamId, 'usage', 'storage', 'breakdown'] as const,
  personalUsage: (teamId: string, days: number) =>
    ['teams', teamId, 'usage', 'me', days] as const,
}
