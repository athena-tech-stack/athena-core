import { useState, useRef, useEffect, useCallback, useMemo } from 'react'
import { useQuery } from '@tanstack/react-query'

import { useAuthStore } from '@/stores/auth'
import { api, formatApiErrorMessage } from '@/api/client'
import { inspectorSessionKeys } from '@/api/queryKeys'
import { useDiscoveryOptional } from '@/context/DiscoveryContext'
import { useRealTime } from '@/context/RealTimeContext'
import type { Event } from '@/types'
import {
  parseInspectorMessage,
  type ArtifactMeta,
  type InspectorInitMessage,
  type InspectorRuntimeFailure,
  type InspectorSessionBootstrap,
  type MetricPointPage,
  type MetricSeriesListResult,
  type UIToInspectorMessage,
} from '@/types/inspector'
import { runColorForNumber } from '@/constants/runColors'
import {
  clearInspectorState,
  getInspectorStateKey,
  loadInspectorState,
  saveInspectorState,
} from '@/utils/inspectorState'
import { parseOverlayInspectorId } from '@/utils/overlayInspectorId'

import { inspectorDataError } from '@/inspectors/dataError'
import { InspectorAdmission } from '@/inspectors/InspectorAdmission'
import type { ArtifactWatch } from '@/inspectors/ArtifactWatch'
import { inspectorData, inspectorAuthorityRevision } from '@/inspectors/inspectorData'
import { inspectorQueryKey } from '@/inspectors/InspectorDataCoordinator'
import {
  inspectorOperationError, inspectorRequestOptions, observeInspectorHandoff, observeInspectorOperation,
  type InspectorOperation,
} from '@/inspectors/requestDiagnostics'
export { INSPECTOR_ARTIFACT_MAX_BYTES, INSPECTOR_ARTIFACT_TIMEOUT_MS } from '@/inspectors/InspectorDataCoordinator'
const ASSET_GRANT_RETRY_MS = 60_000

type ArtifactMetaMessage = Extract<UIToInspectorMessage, { type: 'artifact_meta' }>
interface RawArtifactMetaResponse {
  matched_run_id?: string
  id?: string
  name?: string | null
  run_id?: string | null
  format?: string | null
  mime_type?: string | null
  node_id?: string | null
  tags?: string[]
  metadata?: Record<string, unknown>
  created_at?: string | null
  size_bytes?: number | null
  content_hash?: string | null
}

interface RawArtifactDataResponse {
  artifact_id?: string
  delivery_kind?: string | null
  access_url?: string | null
  expires_at?: string | null
}

interface BuildInspectorBundleUrlOptions {
  bundleVersion: number
  bundleUrl?: string | null
}

interface UseInspectorBridgeOptions {
  iframeRef: React.RefObject<HTMLIFrameElement>
  inspectorId: string
  packageName: string
  labId: string
  runIds: string[]
  inputs?: Record<string, unknown>
  attachmentId?: string | null
  enabled?: boolean
  recordDiagnostics?: boolean
  buildStatus?: string | null
  buildError?: string | null
}

interface UseInspectorBridgeReturn {
  isReady: boolean
  failure: InspectorRuntimeFailure | null
  reportFailure: (failure: InspectorRuntimeFailure) => void
  bundleVersion: number
  bundleUrl: string | null
  sessionBootstrap: InspectorSessionBootstrap | null
  sessionError: string | null
  sessionLoading: boolean
  resetBridge: () => void
  reloadBridge: () => void
  retryBridge: () => Promise<void>
}

interface InspectorSessionContextPayload {
  package_name: string
  run_ids: string[]
}

interface InspectorSurfaceRoute {
  sessionEndpoint: string
}

interface InspectorSessionQueryResults {
  get_run_profile: { profile: Record<string, unknown> | null }
  get_artifact_meta: RawArtifactMetaResponse
  list_metric_series: MetricSeriesListResult
  read_metric_points: MetricPointPage
  query_events: { events?: Event[] }
  search_artifacts: { artifacts?: RawArtifactMetaResponse[]; next_cursor?: string | null }
}

function appendBundleUrlParams(
  basePath: string,
  params: Record<string, string | number | null | undefined>,
): string {
  const search = new URLSearchParams()
  Object.entries(params).forEach(([key, value]) => {
    if (value !== null && value !== undefined) {
      search.set(key, String(value))
    }
  })
  const queryString = search.toString()
  if (!queryString) {
    return basePath
  }
  return `${basePath}${basePath.includes('?') ? '&' : '?'}${queryString}`
}

function resolveInspectorSurfaceRoute({
  attachmentId,
}: {
  attachmentId?: string | null
}): InspectorSurfaceRoute | null {
  if (attachmentId) {
    const encodedAttachmentId = encodeURIComponent(attachmentId)
    return {
      sessionEndpoint: `/attachments/${encodedAttachmentId}/inspector-sessions`,
    }
  }
  return null
}

/**
 * Add cache-busting state to the exact isolated bundle URL minted by the
 * server. The browser never constructs an inspector asset authority or grant.
 */
export function buildInspectorBundleUrl({
  bundleVersion,
  bundleUrl = null,
}: BuildInspectorBundleUrlOptions): string | null {
  return bundleUrl
    ? appendBundleUrlParams(bundleUrl, { v: bundleVersion })
    : null
}

export function buildArtifactMetaMessage(
  requestId: string,
  artifactId: string,
  meta: RawArtifactMetaResponse,
): ArtifactMetaMessage {
  return {
    type: 'artifact_meta',
    request_id: requestId,
    artifact: {
      id: typeof meta.id === 'string' && meta.id ? meta.id : artifactId,
      name: meta.name ?? '',
      run_id: meta.run_id ?? null,
      format: meta.format ?? null,
      mime_type: meta.mime_type ?? null,
      node_id: meta.node_id ?? null,
      tags: meta.tags ?? [],
      metadata: meta.metadata ?? {},
      created_at: meta.created_at ?? null,
      size_bytes: meta.size_bytes ?? null,
      content_hash: meta.content_hash ?? null,
    },
  }
}

function normalizeArtifactMeta(meta: RawArtifactMetaResponse): ArtifactMeta | null {
  if (typeof meta.id !== 'string' || !meta.id) return null
  return {
    id: meta.id,
    ...(meta.matched_run_id ? { matched_run_id: meta.matched_run_id } : {}),
    name: meta.name ?? '',
    run_id: meta.run_id ?? null,
    format: meta.format ?? null,
    mime_type: meta.mime_type ?? null,
    node_id: meta.node_id ?? null,
    tags: Array.isArray(meta.tags) ? meta.tags : [],
    metadata: meta.metadata ?? {},
    size_bytes: meta.size_bytes ?? null,
    content_hash: meta.content_hash ?? null,
    created_at: meta.created_at ?? null,
  }
}

function normalizeArtifactList(artifacts: RawArtifactMetaResponse[]): ArtifactMeta[] {
  return artifacts.flatMap((artifact) => {
    const normalized = normalizeArtifactMeta(artifact)
    return normalized ? [normalized] : []
  })
}

export function inspectorSubscriptionKey(inspectorId: string, subscriptionId: string): string {
  return JSON.stringify(['inspector', inspectorId, subscriptionId])
}

export function resolveInspectorSubscriptionRunIds(
  requestedRunIds: string[],
  admittedRunIds: string[],
): string[] | null {
  const admitted = new Set(admittedRunIds)
  if (requestedRunIds.some((runId) => !admitted.has(runId))) return null
  return [...new Set(requestedRunIds)]
}

function inspectorQueryLimit(value: number | undefined): number {
  return Math.min(Math.max(value ?? 1000, 1), 1000)
}

function buildInspectorSessionContext({
  packageName,
  runIds,
}: {
  packageName: string
  runIds: string[]
}): InspectorSessionContextPayload {
  return {
    package_name: packageName,
    run_ids: runIds,
  }
}

/**
 * Unified inspector bridge hook that handles all inspector communication
 * regardless of run count. Replaces both useInspectorMessages and
 * useComparisonInspector.
 *
 * Single-run is just multi-run with runIds.length === 1.
 */
export function useInspectorBridge({
  iframeRef,
  inspectorId,
  packageName,
  labId,
  runIds: requestedRunIds,
  inputs = {},
  attachmentId = null,
  enabled = true,
  recordDiagnostics = false,
  buildStatus = null,
  buildError = null,
}: UseInspectorBridgeOptions): UseInspectorBridgeReturn {
  useAuthStore(state => state.token)
  useAuthStore(state => state.logoutVersion)
  const authorityRevision = inspectorAuthorityRevision()
  const runScope = JSON.stringify(requestedRunIds)
  const runIds = useMemo(() => JSON.parse(runScope) as string[], [runScope])
  const [isReady, setIsReady] = useState(false)
  const [failure, setFailure] = useState<InspectorRuntimeFailure | null>(null)
  const bundleFingerprintRef = useRef<string | null>(null)
  const terminalFailureRef = useRef(false)
  const [bundleVersion, setBundleVersion] = useState(Date.now())
  const subscriptionGenerationRef = useRef(0)
  const eventLeasesRef = useRef(new Map<string, () => void>())
  const activeSubscriptionsRef = useRef<Set<string>>(new Set())
  const metricWatchesRef = useRef(new Map<string, AbortController>())
  const artifactWatchesRef = useRef(new Map<string, { watch: ArtifactWatch; controller: AbortController }>())
  const cancellableRequestsRef = useRef(new Map<string, AbortController>())
  const bridgeRequestsRef = useRef(new AbortController())
  const admission = useMemo(() => new InspectorAdmission(), [])
  const prevInputsRef = useRef<string>(JSON.stringify(inputs))
  const prevSessionKeyRef = useRef<string | null>(null)
  const inspectorOriginRef = useRef<string>('')
  const bridgeGenerationRef = useRef(0)
  const bridgeReadyRef = useRef(false)
  const retiringWindowRef = useRef<Window | null>(null)
  const pendingReadyRef = useRef<{ source: Window; origin: string } | null>(null)
  const isSavingRef = useRef(false)
  const inputsRef = useRef(inputs)
  inputsRef.current = inputs
  const bridgeSessionIdentity = JSON.stringify([authorityRevision, labId, inspectorId, attachmentId, packageName, enabled])
  const bridgeSessionIdentityRef = useRef(bridgeSessionIdentity)
  bridgeSessionIdentityRef.current = bridgeSessionIdentity

  const discovery = useDiscoveryOptional()
  const catalogSource = discovery?.sources?.find(source => source.source_id === `attachment:${attachmentId}`)
  const catalogBindingId = catalogSource?.source_kind === 'attachment' ? catalogSource.inspector_binding_id : null
  const { subscribeToEvents, unsubscribeFromEvents, waitForRunEventHandoff } = useRealTime()

  const clearActiveSubscriptions = useCallback(() => {
    subscriptionGenerationRef.current += 1
    activeSubscriptionsRef.current.forEach((id) => unsubscribeFromEvents(id))
    activeSubscriptionsRef.current.clear()
    eventLeasesRef.current.forEach(release => release())
    eventLeasesRef.current.clear()
    artifactWatchesRef.current.forEach(({ controller }) => controller.abort())
    artifactWatchesRef.current.clear()
    metricWatchesRef.current.forEach(controller => controller.abort())
    metricWatchesRef.current.clear()
  }, [unsubscribeFromEvents])

  const abortBridgeRequests = useCallback(() => {
    bridgeRequestsRef.current.abort()
    bridgeRequestsRef.current = new AbortController()
    cancellableRequestsRef.current.forEach((controller) => controller.abort())
    cancellableRequestsRef.current.clear()
  }, [])

  const serializedInputs = useMemo(() => JSON.stringify(inputs), [inputs])
  const surfaceRoute = useMemo(
    () => resolveInspectorSurfaceRoute({ attachmentId }),
    [attachmentId],
  )
  const sessionContext = useMemo(
    () => buildInspectorSessionContext({
      packageName,
      runIds,
    }),
    [
      packageName,
      runIds,
    ],
  )
  const bootstrapEnabled = enabled && Boolean(surfaceRoute && runIds.length > 0)

  const {
    data: inspectorSession,
    error: sessionBootstrapError,
    isFetching: bootstrapLoading,
    refetch: refetchSessionBootstrap,
  } = useQuery({
    queryKey: inspectorSessionKeys.session(authorityRevision, catalogBindingId, attachmentId, packageName, runIds),
    queryFn: async ({ signal }): Promise<InspectorSessionBootstrap> => {
      if (!surfaceRoute) {
        throw new Error('Inspector surface is required for session bootstrap')
      }
      return inspectorData().request(
        'POST inspector-sessions/bootstrap', signal,
        (requestSignal, attempt) => api.post<InspectorSessionBootstrap>(
          `${surfaceRoute.sessionEndpoint}/bootstrap`,
          { ...sessionContext, inputs },
          inspectorRequestOptions(requestSignal, attempt),
        ),
      )
    },
    // The coordinator owns the whole retry budget, including stalled requests.
    retry: false,
    enabled: bootstrapEnabled,
    staleTime: 30_000,
    // A fresh bootstrap supplies a new asset grant without replacing the iframe.
    refetchInterval: (query) => {
      const bootstrap = query.state.data
      if (!bootstrap) return false
      return query.state.error ? ASSET_GRANT_RETRY_MS : bootstrap.asset_grant_renew_after_seconds * 1000
    },
    refetchOnWindowFocus: (query) => {
      const bootstrap = query.state.data
      return Boolean(bootstrap && query.state.dataUpdatedAt > 0
        && Date.now() - query.state.dataUpdatedAt >= bootstrap.asset_grant_renew_after_seconds * 1000)
    },
  })

  const sessionBootstrap = enabled ? inspectorSession : undefined
  const sessionRuns = useMemo(() => sessionBootstrap?.runs.map(run => ({
    ...run, color: runColorForNumber(run.run_number),
  })) ?? null, [sessionBootstrap])
  const sessionError = enabled && !inspectorSession && sessionBootstrapError
    ? formatApiErrorMessage(sessionBootstrapError, String(sessionBootstrapError)) : null
  const sessionLoading = bootstrapLoading
  const sessionBootstrapRef = useRef<InspectorSessionBootstrap | null>(sessionBootstrap ?? null)
  const sessionErrorRef = useRef<string | null>(sessionError)

  sessionBootstrapRef.current = sessionBootstrap ?? null
  sessionErrorRef.current = sessionError
  if (sessionBootstrap) inspectorOriginRef.current = sessionBootstrap.inspector_origin
  // Admission changes release only scopes that actually lost a selected Run.
  useEffect(() => {
    admission.update(runIds, sessionBootstrap ?? null, sessionError)
  }, [admission, runIds, sessionBootstrap, sessionError])

  useEffect(() => {
    if (!enabled || !isReady || !iframeRef.current?.isConnected || !sessionBootstrap?.bundle_url) return
    const bundle = new URL(sessionBootstrap.bundle_url)
    if (bundle.origin !== sessionBootstrap.inspector_origin || !bundle.pathname.endsWith('/dist/index.html')) return
    const grant = bundle.searchParams.get('grant')
    if (!grant) return
    // Loading this exact URL already exchanged its grant for the asset cookie.
    if (new URL(iframeRef.current.src).searchParams.get('grant') === grant) return
    const revisionPath = /\/bundles\/[^/]+\/[^/]+\/dist\/index\.html$/.exec(bundle.pathname)
    if (!revisionPath) return
    const renewalUrl = new URL(bundle)
    renewalUrl.pathname = `${bundle.pathname.slice(0, revisionPath.index)}/__grant`
    renewalUrl.search = ''
    let cancelled = false
    let retryTimer: ReturnType<typeof setTimeout> | null = null
    const renew = async () => {
      try {
        const response = await fetch(renewalUrl.toString(), {
          method: 'POST',
          credentials: 'include',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({ grant }),
        })
        if (!response.ok) throw new Error('Inspector asset grant renewal failed')
      } catch {
        if (!cancelled) retryTimer = setTimeout(() => { void renew() }, ASSET_GRANT_RETRY_MS)
      }
    }
    void renew()
    return () => {
      cancelled = true
      if (retryTimer) clearTimeout(retryTimer)
    }
  }, [enabled, iframeRef, isReady, sessionBootstrap?.bundle_url, sessionBootstrap?.inspector_origin])

  const diagnosticInspectorId = recordDiagnostics ? parseOverlayInspectorId(inspectorId)?.rowId : null
  const reportedFailureIdsRef = useRef(new Set<string>())
  const reportFailure = useCallback((observation: InspectorRuntimeFailure) => {
    const failureId = observation.request_context?.failure_id
    if (failureId) {
      const reported = reportedFailureIdsRef.current
      if (reported.has(failureId)) return
      reported.add(failureId)
      if (reported.size > 256) reported.delete(reported.values().next().value!)
    }
    const bounded: InspectorRuntimeFailure = {
      kind: observation.kind,
      recoverable: observation.recoverable,
      message: observation.message.slice(0, 4096).replace(/[\uD800-\uDBFF]$/, ''),
      ...(observation.stack ? { stack: observation.stack.slice(0, 8192).replace(/[\uD800-\uDBFF]$/, '') } : {}),
      ...(observation.request_context ? { request_context: observation.request_context } : {}),
      ...(observation.run_ids ? { run_ids: observation.run_ids } : {}),
    }
    if (!bounded.recoverable) {
      terminalFailureRef.current = true
      bridgeReadyRef.current = false
      setIsReady(false)
      abortBridgeRequests()
      clearActiveSubscriptions()
    }
    setFailure((current) => current && !current.recoverable && bounded.recoverable ? current : bounded)
    if (diagnosticInspectorId && attachmentId) {
      // Collection belongs only to the owner overlay. The store derives the
      // owner/source from this identity and independently admits every Run.
      void api.post(
        `/labs/${encodeURIComponent(labId)}/attachments/${encodeURIComponent(attachmentId)}/inspectors/${encodeURIComponent(diagnosticInspectorId)}/diagnostics`,
        {
          ...bounded,
          ...(bundleFingerprintRef.current ? { bundle_fingerprint: bundleFingerprintRef.current } : {}),
          run_ids: bounded.run_ids ?? sessionBootstrapRef.current?.runs.map(run => run.id) ?? [],
        },
      ).catch(() => { /* Retain the original local failure if collection fails. */ })
    }
  }, [abortBridgeRequests, attachmentId, clearActiveSubscriptions, diagnosticInspectorId, labId])

  const resetBridge = useCallback(() => {
    bridgeGenerationRef.current += 1
    abortBridgeRequests()
    clearActiveSubscriptions()
    bridgeReadyRef.current = false
    pendingReadyRef.current = null
    bundleFingerprintRef.current = null
    reportedFailureIdsRef.current.clear()
    terminalFailureRef.current = false
    setFailure(null)
    prevSessionKeyRef.current = null
    setIsReady(false)
  }, [abortBridgeRequests, clearActiveSubscriptions])

  const reloadBridge = useCallback(() => {
    // React replaces the iframe after this reset. Ignore queued messages from
    // the departing browsing context, including a late ready handshake.
    retiringWindowRef.current = iframeRef.current?.contentWindow ?? retiringWindowRef.current
    resetBridge()
    setBundleVersion(current => Math.max(Date.now(), current + 1))
  }, [iframeRef, resetBridge])

  useEffect(() => () => {
    bridgeGenerationRef.current += 1
    abortBridgeRequests()
  }, [abortBridgeRequests, bridgeSessionIdentity])

  const retryBridge = useCallback(async () => {
    if (!enabled) return
    // Own the reload at request time. Bootstrap results stay in their query scope;
    // completing an old retry must never mutate the current frame's identity.
    reloadBridge()
    await refetchSessionBootstrap()
  }, [enabled, refetchSessionBootstrap, reloadBridge])

  const observedAuthority = useRef(authorityRevision)
  useEffect(() => {
    if (observedAuthority.current === authorityRevision) return
    observedAuthority.current = authorityRevision
    reloadBridge()
  }, [authorityRevision, reloadBridge])

  const buildTarget = attachmentId ? `attachment:${attachmentId}:${catalogBindingId}:${packageName}` : null
  const loadableBuildSignal = useMemo(() => {
    if (!attachmentId || !discovery) return null
    const sourceId = `attachment:${attachmentId}`
    const inspector = discovery.surfaceInspectors.find((candidate) => (
      candidate.source_id === sourceId && candidate.name === packageName
    ))
    return inspector?.build_status === 'succeeded' || inspector?.build_status === 'skipped'
      ? inspector.bundle_revision ? `${sourceId}:${packageName}:${inspector.bundle_revision}` : null
      : null
  }, [attachmentId, discovery, packageName])
  const observedBuildRef = useRef({
    target: buildTarget,
    signal: loadableBuildSignal,
  })

  useEffect(() => {
    resetBridge()
  }, [attachmentId, catalogBindingId, enabled, packageName, resetBridge])

  const executeInspectorSessionQuery = useCallback(
    async <TName extends keyof InspectorSessionQueryResults>(
      queryName: TName,
      params: Record<string, unknown>,
      signal?: AbortSignal,
      identity: Pick<InspectorOperation, 'bridge_request_id' | 'subscription_id'> = {},
    ): Promise<InspectorSessionQueryResults[TName]> => {
      if (!surfaceRoute) throw new Error('Inspector surface is required for inspector queries')
      const lifetime = AbortSignal.any([bridgeRequestsRef.current.signal, ...(signal ? [signal] : [])])
      const requestedIds = queryName === 'get_run_profile' ? [params.run_id as string]
        : queryName === 'read_metric_points'
        ? [(params.series as { run_id: string }).run_id]
        : Array.isArray(params.run_ids)
          ? params.run_ids as string[] : admission.runIds
      if (queryName !== 'get_artifact_meta' && !resolveInspectorSubscriptionRunIds(requestedIds, admission.runIds)) {
        throw new Error('Inspector query may only target admitted runs')
      }
      const lease = admission.acquire(queryName === 'get_artifact_meta' ? [] : requestedIds, lifetime)
      const requestSignal = lease.signal
      requestSignal.throwIfAborted()
      return observeInspectorOperation({
        operation: queryName, run_ids: requestedIds, params, ...identity,
        ...(typeof params.artifact_id === 'string' ? { artifact_id: params.artifact_id } : {}),
      }, async () => {
        const currentBootstrap = sessionBootstrapRef.current ?? await admission.ready(requestSignal)
        requestSignal.throwIfAborted()
        // Mutable snapshots start only after this exact Run scope has a watch
        // checkpoint. Immutable artifact metadata and profiles need no live handoff.
        if (queryName !== 'get_artifact_meta' && queryName !== 'get_run_profile') {
          await observeInspectorHandoff(() => waitForRunEventHandoff(requestedIds, AbortSignal.any([requestSignal, AbortSignal.timeout(5_000)])))
          requestSignal.throwIfAborted()
        }
        const body = {
          session_key: currentBootstrap.session_key,
          context: { package_name: currentBootstrap.package_name, run_ids: currentBootstrap.runs.map(run => run.id) },
          query_name: queryName,
          params,
        }
        const coordinator = inspectorData()
        const read = (signal: AbortSignal) => coordinator.request(
          'POST inspector-sessions/query', signal,
          (requestSignal, attempt) => api.post<InspectorSessionQueryResults[TName]>(`${surfaceRoute.sessionEndpoint}/query`, body, inspectorRequestOptions(requestSignal, attempt)),
        )
        if (queryName === 'read_metric_points') {
          return coordinator.query(inspectorQueryKey([labId, queryName, params]), requestSignal,
            signal => coordinator.request('POST inspector-sessions/authorize-metric-read', signal,
              (requestSignal, attempt) => api.post<void>(`${surfaceRoute.sessionEndpoint}/authorize-metric-read`, body, inspectorRequestOptions(requestSignal, attempt))),
            read)
        }
        if (queryName === 'search_artifacts' && params.selection === 'latest_per_run' && requestedIds.length > 0) {
          const sharedParams = { ...params }
          delete sharedParams.run_ids
          const batchKey = inspectorQueryKey([
            labId,
            surfaceRoute.sessionEndpoint,
            currentBootstrap.session_key,
            queryName,
            sharedParams,
          ])
          return coordinator.coalesceLatestRuns(
            batchKey,
            requestedIds,
            requestSignal,
            (mergedRunIds, batchSignal) => coordinator.request(
              'POST inspector-sessions/query', batchSignal,
              (attemptSignal, attempt) => api.post<InspectorSessionQueryResults['search_artifacts']>(
                `${surfaceRoute.sessionEndpoint}/query`,
                {
                  ...body,
                  params: mergedRunIds.length === requestedIds.length && params.run_ids === undefined
                    ? sharedParams
                    : { ...sharedParams, run_ids: mergedRunIds },
                },
                inspectorRequestOptions(attemptSignal, attempt),
              ),
            ),
            (response, waiterRunIds) => {
              const allowed = new Set(waiterRunIds)
              const artifacts = response.artifacts ?? []
              if (allowed.size === 0 || artifacts.every(artifact => artifact.matched_run_id === undefined && artifact.run_id === undefined)) {
                return response
              }
              return {
                artifacts: artifacts.filter(artifact => {
                  const matched = artifact.matched_run_id ?? artifact.run_id
                  return typeof matched === 'string' && allowed.has(matched)
                }),
                next_cursor: response.next_cursor ?? null,
              }
            },
          ) as Promise<InspectorSessionQueryResults[TName]>
        }
        return read(requestSignal)
      }).finally(lease.release)
    },
    [admission, labId, surfaceRoute, waitForRunEventHandoff],
  )

  const fetchInspectorSessionArtifactAccess = useCallback(
    async (artifactId: string, signal: AbortSignal): Promise<RawArtifactDataResponse> => {
      if (!surfaceRoute) throw new Error('Inspector surface is required for inspector artifact reads')
      const currentBootstrap = sessionBootstrapRef.current ?? await admission.ready(signal)
      return inspectorData().request('POST inspector-sessions/artifacts/:artifact_id/data', signal, (requestSignal, attempt) => api.post<RawArtifactDataResponse>(
        `${surfaceRoute.sessionEndpoint}/artifacts/${artifactId}/data`,
        {
          session_key: currentBootstrap.session_key,
          context: {
            package_name: currentBootstrap.package_name,
            run_ids: currentBootstrap.runs.map(run => run.id),
          },
        },
        inspectorRequestOptions(requestSignal, attempt),
      ))
    },
    [admission, surfaceRoute],
  )

  useEffect(() => {
    if (!enabled || buildTarget !== observedBuildRef.current.target) {
      observedBuildRef.current = {
        target: buildTarget,
        signal: loadableBuildSignal,
      }
      return
    }
    if (
      loadableBuildSignal === null
      || loadableBuildSignal === observedBuildRef.current.signal
    ) {
      return
    }
    observedBuildRef.current.signal = loadableBuildSignal
    void refetchSessionBootstrap()
  }, [buildTarget, enabled, loadableBuildSignal, refetchSessionBootstrap, resetBridge])

  const admittedBundle = sessionBootstrap?.bundle_url
    ? new URL(sessionBootstrap.bundle_url).pathname : null
  const observedBundleRef = useRef<{ target: string | null; path: string | null }>({ target: buildTarget, path: null })
  useEffect(() => {
    if (observedBundleRef.current.target !== buildTarget) {
      observedBundleRef.current = { target: buildTarget, path: admittedBundle }
      return
    }
    if (!admittedBundle || observedBundleRef.current.path === admittedBundle) return
    const replacing = observedBundleRef.current.path !== null
    observedBundleRef.current.path = admittedBundle
    if (replacing) {
      reloadBridge()
    }
  }, [admittedBundle, buildTarget, reloadBridge])

  useEffect(() => {
    if (!enabled) return
    if (buildStatus === 'failed') {
      setFailure({ kind: 'build', recoverable: true, message: buildError || 'The inspector source failed to build.' })
    } else {
      setFailure((current) => current?.kind === 'build' ? null : current)
    }
  }, [buildStatus, buildError, bundleVersion, enabled])

  useEffect(() => {
    if (sessionError) {
      reportFailure({ kind: 'bootstrap', recoverable: false, message: sessionError })
    } else {
      setFailure((current) => current?.kind === 'bootstrap' ? null : current)
    }
  }, [sessionError, bundleVersion, reportFailure])

  const sentRunContextRef = useRef<string | null>(null)
  const sendInitMessage = useCallback(() => {
    if (!iframeRef.current?.contentWindow) return
    if (sessionErrorRef.current || !sessionBootstrapRef.current || !sessionRuns) {
      return
    }

    const stateKey = getInspectorStateKey(labId, inspectorId)
    const savedState = loadInspectorState(stateKey)
    const currentBootstrap = sessionBootstrapRef.current
    const msg: InspectorInitMessage = {
      type: 'init',
      subscription_generation: subscriptionGenerationRef.current,
      inspector_id: inspectorId,
      lab_id: labId,
      inputs: inputsRef.current,
      runs: sessionRuns,
      saved_state: savedState,
    }
    iframeRef.current.contentWindow.postMessage(msg, inspectorOriginRef.current)
    sentRunContextRef.current = JSON.stringify(sessionRuns)
    prevSessionKeyRef.current = currentBootstrap?.session_key ?? null
  }, [iframeRef, inspectorId, labId, sessionRuns])

  const acceptReady = useCallback(() => {
    if (terminalFailureRef.current) return
    pendingReadyRef.current = null
    bridgeGenerationRef.current += 1
    abortBridgeRequests()
    clearActiveSubscriptions()
    bridgeReadyRef.current = true
    setIsReady(true)
    sendInitMessage()
  }, [abortBridgeRequests, clearActiveSubscriptions, sendInitMessage])

  useEffect(() => {
    const pending = pendingReadyRef.current
    if (!enabled || !sessionBootstrap || !pending) return
    pendingReadyRef.current = null
    // The frame may finish loading while its next run scope is bootstrapping.
    // Retain only the handshake, and trust it only after current admission.
    if (pending.source === iframeRef.current?.contentWindow
      && pending.origin === sessionBootstrap.inspector_origin) acceptReady()
  }, [acceptReady, enabled, iframeRef, sessionBootstrap])

  useEffect(() => {
    if (serializedInputs === prevInputsRef.current) return
    prevInputsRef.current = serializedInputs
    if (!isReady || !iframeRef.current?.contentWindow) return
    sendInitMessage()
  }, [iframeRef, isReady, sendInitMessage, serializedInputs])

  useEffect(() => {
    if (!isReady || !iframeRef.current?.contentWindow) return
    const sessionKey = sessionBootstrap?.session_key ?? null
    if (!sessionKey || sessionKey === prevSessionKeyRef.current) return
    prevSessionKeyRef.current = sessionKey
    sendInitMessage()
  }, [iframeRef, isReady, sendInitMessage, sessionBootstrap?.session_key])

  useEffect(() => {
    if (!isReady || !sessionRuns || !sessionBootstrap || !iframeRef.current?.contentWindow
      || prevSessionKeyRef.current !== sessionBootstrap.session_key) return
    const serialized = JSON.stringify(sessionRuns)
    if (sentRunContextRef.current === serialized) return
    sentRunContextRef.current = serialized
    iframeRef.current.contentWindow.postMessage({
      type: 'run_context', subscription_generation: subscriptionGenerationRef.current, runs: sessionRuns,
    }, inspectorOriginRef.current)
  }, [iframeRef, isReady, sessionBootstrap, sessionRuns])

  useEffect(() => {
    const stateKey = getInspectorStateKey(labId, inspectorId)
    const handler = ((event: CustomEvent<{ key: string; state: Record<string, unknown> }>) => {
      if (isSavingRef.current) return
      if (event.detail.key !== stateKey) return
      if (!inspectorOriginRef.current) return
      iframeRef.current?.contentWindow?.postMessage(
        { type: 'update_state', state: event.detail.state },
        inspectorOriginRef.current,
      )
    }) as EventListener
    window.addEventListener('inspector-state-changed', handler)
    return () => window.removeEventListener('inspector-state-changed', handler)
  }, [iframeRef, inspectorId, labId])

  const handleMessage = useCallback(async (event: MessageEvent) => {
    if (event.source !== iframeRef.current?.contentWindow
      || event.source === retiringWindowRef.current) return
    if (event.data?.type === 'ready' && !sessionBootstrapRef.current) {
      pendingReadyRef.current = { source: event.source as Window, origin: event.origin }
      return
    }
    const expectedOrigin = inspectorOriginRef.current
    if (!expectedOrigin) {
      if (event.data?.type === 'ready') {
        pendingReadyRef.current = { source: event.source as Window, origin: event.origin }
      }
      return
    }
    if (event.origin !== expectedOrigin) return
    const admittedRunIds = admission.runIds
    const responseGeneration = bridgeGenerationRef.current
    const responseSessionIdentity = bridgeSessionIdentityRef.current
    const responseWindow = event.source as Window
    const postResponse = (message: unknown, transfer?: Transferable[]) => {
      if (
        bridgeGenerationRef.current !== responseGeneration
        || bridgeSessionIdentityRef.current !== responseSessionIdentity
        || responseWindow !== iframeRef.current?.contentWindow
        || inspectorOriginRef.current !== expectedOrigin
      ) return
      if (typeof message === 'object' && message !== null && 'type' in message) {
        const response = message as Record<string, unknown>
        const payload = response.type === 'metric_watch' ? response.update as Record<string, unknown> : response
        const errorMessage = response.type === 'error' ? response.message
          : response.type === 'artifact_watch' || response.type === 'metric_watch' ? payload.error : null
        const { diagnostic, ...wirePayload } = payload
        if (typeof errorMessage === 'string' && errorMessage && response.code !== 'REQUEST_CANCELLED') {
          reportFailure((diagnostic as InspectorRuntimeFailure | undefined) ?? {
            kind: response.type !== 'error' || (response.request_id && !['INVALID_INSPECTOR_MESSAGE', 'BRIDGE_NOT_READY'].includes(String(response.code))) ? 'data' : 'bridge',
            recoverable: true, message: errorMessage,
          })
        }
        // Request observations stay in the trusted parent. The iframe receives render state.
        message = response.type === 'metric_watch' ? { ...response, update: wirePayload } : wirePayload
      }
      if (transfer) responseWindow.postMessage(message, expectedOrigin, transfer)
      else responseWindow.postMessage(message, expectedOrigin)
    }
    const msg = parseInspectorMessage(event.data)
    if (!msg) {
      const requestId = typeof event.data === 'object'
        && event.data !== null
        && typeof (event.data as Record<string, unknown>).request_id === 'string'
        ? (event.data as Record<string, unknown>).request_id as string
        : null
      const malformed = event.data as Record<string, unknown> | null
      if (malformed && typeof malformed.subscription_id === 'string') {
        if (malformed.type === 'watch_points') postResponse({ type: 'metric_watch', subscription_id: malformed.subscription_id, update: { type: 'error', error: 'Metric watch request is malformed' } })
        if (malformed.type === 'watch_artifacts') postResponse({ type: 'artifact_watch', subscription_id: malformed.subscription_id, artifacts: [], next_cursor: null, loading: false, error: 'Artifact watch request is malformed' })
      }
      if (requestId) {
        postResponse({
          type: 'error',
          request_id: requestId,
          code: 'INVALID_INSPECTOR_MESSAGE',
          message: 'Inspector request is malformed',
        })
      }
      return
    }

    if (!['ready', 'inspector_error', 'inspector_bundle'].includes(msg.type) && !bridgeReadyRef.current) {
      postResponse({
        type: 'error',
        code: 'BRIDGE_NOT_READY',
        message: 'Inspector must send ready before sending requests',
        ...('request_id' in msg ? { request_id: msg.request_id } : {}),
      })
      return
    }

    switch (msg.type) {
      case 'ready': {
        acceptReady()
        break
      }

      case 'cancel_request':
        cancellableRequestsRef.current.get(msg.request_id)?.abort()
        cancellableRequestsRef.current.delete(msg.request_id)
        break

      case 'get_run_profile': {
        cancellableRequestsRef.current.get(msg.request_id)?.abort()
        const controller = new AbortController()
        cancellableRequestsRef.current.set(msg.request_id, controller)
        try {
          const result = await executeInspectorSessionQuery('get_run_profile', { run_id: msg.run_id }, controller.signal, { bridge_request_id: msg.request_id })
          postResponse({ type: 'run_profile', request_id: msg.request_id, profile: result.profile })
        } catch (error) {
          if (!controller.signal.aborted) postResponse(error instanceof DOMException && error.name === 'AbortError'
            ? { type: 'error', code: 'REQUEST_CANCELLED', request_id: msg.request_id, message: 'Inspector selection changed' }
            : { type: 'error', code: 'GET_RUN_PROFILE_ERROR', request_id: msg.request_id, message: String(error), ...inspectorDataError(error) })
        } finally {
          controller.abort()
          if (cancellableRequestsRef.current.get(msg.request_id) === controller) cancellableRequestsRef.current.delete(msg.request_id)
        }
        break
      }

      case 'fetch_artifact': {
        cancellableRequestsRef.current.get(msg.request_id)?.abort()
        const controller = new AbortController()
        const signal = AbortSignal.any([controller.signal, bridgeRequestsRef.current.signal])
        cancellableRequestsRef.current.set(msg.request_id, controller)
        try {
          let artifact: ArtifactMeta | null = null
          let admittedScope: string | undefined
          const authorize = async (authorizationSignal: AbortSignal): Promise<string> => {
            while (true) {
              const admitted = await admission.ready(authorizationSignal)
              const [access, meta] = await Promise.all([
                fetchInspectorSessionArtifactAccess(msg.artifact_id, authorizationSignal),
                executeInspectorSessionQuery('get_artifact_meta', { artifact_id: msg.artifact_id }, authorizationSignal, { bridge_request_id: msg.request_id }),
              ])
              if ((await admission.ready(authorizationSignal)).session_key !== admitted.session_key) continue
              artifact = normalizeArtifactMeta(meta)
              if (!artifact) throw new Error('Artifact metadata response is invalid')
              if (!access.access_url) throw new Error('Artifact data response did not include an access URL')
              admittedScope = admitted.session_key
              return access.access_url
            }
          }
          const bytes = await inspectorData().artifact(inspectorQueryKey([labId, msg.artifact_id]), signal, authorize)
          // Producer identity is not admission: a selected Run can reuse another Run's artifact.
          while ((await admission.ready(signal)).session_key !== admittedScope) await authorize(signal)
          signal.throwIfAborted()
          if (!artifact) throw new Error('Artifact metadata response is invalid')
          const resolvedArtifact = artifact as ArtifactMeta
          const data = resolvedArtifact.format === 'json'
            ? JSON.parse(new TextDecoder().decode(bytes))
            : bytes
          postResponse({
            type: 'artifact_data',
            request_id: msg.request_id,
            artifact: resolvedArtifact,
            data,
          }, resolvedArtifact.format === 'json' ? undefined : [bytes])
        } catch (error) {
          if (!signal.aborted) {
            postResponse({
              type: 'error',
              request_id: msg.request_id,
              code: 'FETCH_ARTIFACT_ERROR',
              message: String(error),
              ...inspectorDataError(inspectorOperationError(error, {
                operation: 'fetch_artifact', run_ids: sessionBootstrapRef.current?.runs.map(run => run.id) ?? [],
                bridge_request_id: msg.request_id, artifact_id: msg.artifact_id,
              })),
            })
          }
        } finally {
          controller.abort()
          if (cancellableRequestsRef.current.get(msg.request_id) === controller) {
            cancellableRequestsRef.current.delete(msg.request_id)
          }
        }
        break
      }

      case 'get_artifact_meta':
        try {
          const signal = bridgeRequestsRef.current.signal
          let meta: RawArtifactMetaResponse
          while (true) {
            const admitted = await admission.ready(signal)
            meta = await executeInspectorSessionQuery('get_artifact_meta', { artifact_id: msg.artifact_id }, signal, { bridge_request_id: msg.request_id })
            if ((await admission.ready(signal)).session_key === admitted.session_key) break
          }
          postResponse(buildArtifactMetaMessage(msg.request_id, msg.artifact_id, meta))
        } catch (error) {
          if (error instanceof DOMException && error.name === 'AbortError') {
            postResponse({ type: 'error', code: 'REQUEST_CANCELLED', request_id: msg.request_id, message: 'Inspector selection changed' })
            break
          }
          postResponse({
            type: 'error',
            request_id: msg.request_id,
            code: 'GET_ARTIFACT_META_ERROR',
            message: String(error),
            ...inspectorDataError(error),
          })
        }
        break

      case 'watch_points': {
        const ids = [...new Set(msg.series.map(series => series.run_id))]
        if (!resolveInspectorSubscriptionRunIds(ids, admittedRunIds)) {
          postResponse({ type: 'metric_watch', subscription_id: msg.subscription_id, update: { type: 'error', error: 'Metric watch may only target admitted runs' } })
          break
        }
        const id = inspectorSubscriptionKey(inspectorId, msg.subscription_id)
        metricWatchesRef.current.get(id)?.abort()
        unsubscribeFromEvents(id)
        const controller = new AbortController()
        const lease = admission.acquire(ids, AbortSignal.any([controller.signal, bridgeRequestsRef.current.signal]))
        const watch = inspectorData().watchMetrics(msg.series, msg.mode.max_points ?? 1000,
          lease.signal,
          (request, signal) => executeInspectorSessionQuery('read_metric_points', { series: request.series, mode: request.mode }, signal, { subscription_id: msg.subscription_id }),
          update => postResponse({ type: 'metric_watch', subscription_id: msg.subscription_id, update }),
          () => { lease.release(); controller.abort(); unsubscribeFromEvents(id); activeSubscriptionsRef.current.delete(id); metricWatchesRef.current.delete(id) })
        metricWatchesRef.current.set(id, controller)
        activeSubscriptionsRef.current.add(id)
        subscribeToEvents(id, ids, { eventType: 'metric', names: [...new Set(msg.series.map(series => series.name))] },
          event => watch.event(event), handoff => watch.handoff(handoff.generation, handoff.ready, handoff.error))
        break
      }

      case 'watch_artifacts': {
        const ids = msg.filter.run_ids ?? admittedRunIds
        if (!resolveInspectorSubscriptionRunIds(ids, admittedRunIds)) {
          postResponse({ type: 'artifact_watch', subscription_id: msg.subscription_id, artifacts: [], next_cursor: null, loading: false, error: 'Artifact watch may only target admitted runs' })
          break
        }
        const id = inspectorSubscriptionKey(inspectorId, msg.subscription_id)
        artifactWatchesRef.current.get(id)?.controller.abort()
        artifactWatchesRef.current.delete(id)
        unsubscribeFromEvents(id)
        activeSubscriptionsRef.current.delete(id)
        if (ids.length === 0) {
          postResponse({ type: 'artifact_watch', subscription_id: msg.subscription_id, artifacts: [], next_cursor: null, loading: false, error: null })
          break
        }
        const controller = new AbortController()
        const lease = admission.acquire(ids, AbortSignal.any([controller.signal, bridgeRequestsRef.current.signal]))
        const signal = lease.signal
        signal.addEventListener('abort', () => { unsubscribeFromEvents(id); activeSubscriptionsRef.current.delete(id); artifactWatchesRef.current.delete(id) }, { once: true })
        const watch = inspectorData().watchArtifacts({ ...msg.filter, run_ids: ids }, signal,
          async (filter, requestSignal) => {
            const result = await executeInspectorSessionQuery('search_artifacts', { ...filter }, requestSignal, { subscription_id: msg.subscription_id })
            return { artifacts: normalizeArtifactList(result.artifacts ?? []), next_cursor: result.next_cursor ?? null }
          }, state => postResponse({ type: 'artifact_watch', subscription_id: msg.subscription_id, ...state }))
        artifactWatchesRef.current.set(id, { watch, controller })
        activeSubscriptionsRef.current.add(id)
        subscribeToEvents(id, ids, { eventType: 'artifact_written' }, () => watch.invalidate(), handoff => watch.handoff(handoff.generation, handoff.ready, handoff.error))
        break
      }

      case 'load_artifacts': {
        const id = inspectorSubscriptionKey(inspectorId, msg.subscription_id)
        const entry = artifactWatchesRef.current.get(id)
        if (entry) await entry.watch.loadMore()
        postResponse({ type: 'artifacts_loaded', request_id: msg.request_id })
        break
      }

      case 'subscribe_events': {
        const subscriptionRunIds = resolveInspectorSubscriptionRunIds(msg.run_ids, admittedRunIds)
        if (!subscriptionRunIds) {
          postResponse({
            type: 'error',
            code: 'SUBSCRIBE_EVENTS_ERROR',
            message: 'Event subscription may only target runs in this inspector session',
          })
          break
        }
        const internalSubscriptionId = inspectorSubscriptionKey(inspectorId, msg.subscription_id)
        eventLeasesRef.current.get(internalSubscriptionId)?.()
        if (subscriptionRunIds.length === 0) {
          eventLeasesRef.current.delete(internalSubscriptionId)
          unsubscribeFromEvents(internalSubscriptionId)
          activeSubscriptionsRef.current.delete(internalSubscriptionId)
          break
        }
        const lease = admission.acquire(subscriptionRunIds, bridgeRequestsRef.current.signal)
        let subscribed = true
        eventLeasesRef.current.set(internalSubscriptionId, () => { subscribed = false; lease.release() })
        lease.signal.addEventListener('abort', () => { unsubscribeFromEvents(internalSubscriptionId); activeSubscriptionsRef.current.delete(internalSubscriptionId); eventLeasesRef.current.delete(internalSubscriptionId) }, { once: true })
        const callback = (streamEvent: Event) => {
          if (!subscribed || lease.signal.aborted) return
          postResponse({
            type: 'event',
            subscription_id: msg.subscription_id,
            event: streamEvent,
          })
        }
        subscribeToEvents(internalSubscriptionId, subscriptionRunIds, {
          eventType: msg.filter?.event_type,
          names: msg.filter?.names,
          nodeId: msg.filter?.node_id,
        }, callback, (handoff) => {
          if (!subscribed || lease.signal.aborted) return
          postResponse({
            type: 'subscription_handoff',
            subscription_id: msg.subscription_id,
            ...handoff,
          })
        })
        activeSubscriptionsRef.current.add(internalSubscriptionId)
        break
      }

      case 'unsubscribe_events': {
        const internalSubscriptionId = inspectorSubscriptionKey(inspectorId, msg.subscription_id)
        eventLeasesRef.current.get(internalSubscriptionId)?.()
        eventLeasesRef.current.delete(internalSubscriptionId)
        metricWatchesRef.current.get(internalSubscriptionId)?.abort()
        metricWatchesRef.current.delete(internalSubscriptionId)
        artifactWatchesRef.current.get(internalSubscriptionId)?.controller.abort()
        artifactWatchesRef.current.delete(internalSubscriptionId)
        unsubscribeFromEvents(internalSubscriptionId)
        activeSubscriptionsRef.current.delete(internalSubscriptionId)
        break
      }

      case 'list_series': {
        try {
          const requestedRunIds = resolveInspectorSubscriptionRunIds(
            msg.options.run_ids,
            admittedRunIds,
          )
          if (!requestedRunIds) {
            throw new Error('Metric series query may only target runs in this inspector session')
          }
          const result = requestedRunIds.length === 0 ? { series: [], next_cursor: null } : await executeInspectorSessionQuery('list_metric_series', {
            ...msg.options,
            run_ids: requestedRunIds,
          }, undefined, { bridge_request_id: msg.request_id })
          postResponse({
            type: 'series_list',
            request_id: msg.request_id,
            series: result.series ?? [],
            next_cursor: result.next_cursor ?? null,
          })
        } catch (error) {
          if (error instanceof DOMException && error.name === 'AbortError') {
            postResponse({ type: 'error', code: 'REQUEST_CANCELLED', request_id: msg.request_id, message: 'Inspector selection changed' })
            break
          }
          postResponse({
            type: 'error',
            request_id: msg.request_id,
            code: 'LIST_SERIES_ERROR',
            message: String(error),
            ...inspectorDataError(error),
          })
        }
        break
      }

      case 'read_points': {
        try {
          if (!admittedRunIds.includes(msg.request.series.run_id)) {
            throw new Error('Metric point query may only target runs in this inspector session')
          }
          const result = await executeInspectorSessionQuery('read_metric_points', {
            series: msg.request.series,
            mode: msg.request.mode,
          }, undefined, { bridge_request_id: msg.request_id })
          postResponse({
            ...result,
            type: 'point_page',
            request_id: msg.request_id,
          })
        } catch (error) {
          if (error instanceof DOMException && error.name === 'AbortError') {
            postResponse({ type: 'error', code: 'REQUEST_CANCELLED', request_id: msg.request_id, message: 'Inspector selection changed' })
            break
          }
          postResponse({
            type: 'error',
            request_id: msg.request_id,
            code: 'READ_POINTS_ERROR',
            message: String(error),
            ...inspectorDataError(error),
          })
        }
        break
      }

      case 'query_events': {
        try {
          const result = msg.run_ids.length === 0 ? { events: [] } : await executeInspectorSessionQuery('query_events', {
            run_ids: msg.run_ids,
            event_types: msg.filter?.event_type
              ? [msg.filter.event_type]
              : undefined,
            event_name: msg.filter?.event_name,
            node_id: msg.filter?.node_id,
            limit: inspectorQueryLimit(msg.limit),
          }, undefined, { bridge_request_id: msg.request_id })
          postResponse({
            type: 'event_query',
            request_id: msg.request_id,
            events: result.events ?? [],
          })
        } catch (error) {
          if (error instanceof DOMException && error.name === 'AbortError') {
            postResponse({ type: 'error', code: 'REQUEST_CANCELLED', request_id: msg.request_id, message: 'Inspector selection changed' })
            break
          }
          postResponse({
            type: 'error',
            request_id: msg.request_id,
            code: 'QUERY_EVENTS_ERROR',
            message: String(error),
            ...inspectorDataError(error),
          })
        }
        break
      }

      case 'search_artifacts': {
        try {
          const result = msg.filter.run_ids?.length === 0 ? { artifacts: [], next_cursor: null }
            : await executeInspectorSessionQuery('search_artifacts', { ...msg.filter }, undefined, { bridge_request_id: msg.request_id })
          postResponse({
            type: 'artifact_search',
            request_id: msg.request_id,
            artifacts: normalizeArtifactList(result.artifacts ?? []),
            next_cursor: result.next_cursor ?? null,
          })
        } catch (error) {
          if (error instanceof DOMException && error.name === 'AbortError') {
            postResponse({ type: 'error', code: 'REQUEST_CANCELLED', request_id: msg.request_id, message: 'Inspector selection changed' })
            break
          }
          postResponse({
            type: 'error',
            request_id: msg.request_id,
            code: 'SEARCH_ARTIFACTS_ERROR',
            message: String(error),
            ...inspectorDataError(error),
          })
        }
        break
      }

      case 'inspector_bundle':
        // The entry bytes are fixed for this browsing context.
        if (!bundleFingerprintRef.current) bundleFingerprintRef.current = msg.bundle_fingerprint
        break

      case 'inspector_error':
        // The frame owns rendering failures, never request identity or Run admission.
        reportFailure({ kind: msg.kind, recoverable: msg.recoverable, message: msg.message, stack: msg.stack })
        break

      case 'save_state': {
        const stateKey = getInspectorStateKey(labId, inspectorId)
        isSavingRef.current = true
        const result = saveInspectorState(stateKey, msg.state)
        queueMicrotask(() => {
          isSavingRef.current = false
        })
        if (!result.ok) {
          postResponse({
            type: 'error',
            code: result.error?.includes('exceeds') ? 'STATE_TOO_LARGE' : 'STATE_SAVE_FAILED',
            message: result.error,
          })
        }
        break
      }

      case 'clear_state': {
        const stateKey = getInspectorStateKey(labId, inspectorId)
        clearInspectorState(stateKey)
        break
      }
    }
  }, [
    acceptReady,
    admission,
    executeInspectorSessionQuery,
    fetchInspectorSessionArtifactAccess,
    iframeRef,
    inspectorId,
    labId,
    reportFailure,
    subscribeToEvents,
    unsubscribeFromEvents,
  ])

  useEffect(() => {
    if (!enabled) return
    window.addEventListener('message', handleMessage)
    return () => {
      window.removeEventListener('message', handleMessage)
    }
  }, [enabled, handleMessage])

  useEffect(() => () => clearActiveSubscriptions(), [clearActiveSubscriptions, enabled])

  return {
    isReady: enabled && isReady,
    failure: enabled ? failure : null,
    reportFailure,
    bundleVersion,
    bundleUrl: sessionBootstrap?.bundle_url ?? null,
    sessionBootstrap: sessionBootstrap ?? null,
    sessionError,
    sessionLoading: enabled && sessionLoading,
    resetBridge,
    reloadBridge,
    retryBridge,
  }
}
