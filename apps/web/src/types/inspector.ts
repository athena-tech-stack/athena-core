import { fromJson, type JsonValue } from '@bufbuild/protobuf'
import { NodeTargetSchema, type NodeTargetJson } from '@/api/generated/proto/athena/workflow/v1/workflow_pb'
import type {
  InspectorRunContext, InspectorRuntimeFailure, MetricPoint, MetricPointPage,
  MetricSeriesKey, MetricSeriesListResult,
} from '@athena/contracts/generated/shared-contracts'
export type {
  InspectorRuntimeFailure, MetricPoint, MetricPointPage,
  MetricSeriesKey, MetricSeriesListResult, MetricSeriesSummary,
} from '@athena/contracts/generated/shared-contracts'
import type { Event, Failure } from './index'

// ============================================================================
// Shared types for multi-run support
// ============================================================================

export interface RunContext extends InspectorRunContext {
  color: string // For chart legends (e.g., "#3b82f6")
}

export interface MetricSeriesListOptions {
  target?: NodeTargetJson
  run_ids: string[]
  metric_names?: string[]
  node_id?: string | null
  limit?: number
  cursor?: string
}

export type MetricPointReadMode =
  | { kind: 'sampled'; max_points?: number }
  | { kind: 'raw'; step?: number; limit?: number; cursor?: string; direction?: 'forward' | 'backward' }

export interface MetricPointReadRequest {
  series: MetricSeriesKey
  mode: MetricPointReadMode
}

export interface ArtifactMeta {
  /** Query run selected by latest_per_run; run_id remains the producer. */
  matched_run_id?: string
  id: string
  name: string
  run_id: string | null
  format: string | null
  mime_type: string | null
  node_id: string | null
  tags: string[]
  metadata: Record<string, unknown>
  size_bytes: number | null
  content_hash: string | null
  created_at: string | null
}

export interface InspectorSessionBootstrap {
  session_key: string
  package_name: string
  bundle_url: string
  asset_grant_renew_after_seconds: number
  inspector_origin: string
  runs: InspectorRunContext[]
  inputs: Record<string, unknown>
}

export interface InspectorEventFilter {
  event_type?: string
  names?: string[]
  event_name?: string
  node_id?: string
}

export interface InspectorArtifactFilter {
  target?: NodeTargetJson
  selection?: 'page' | 'latest_per_run'
  run_ids?: string[]
  node_id?: string
  tags?: string[]
  name_pattern?: string
  mime_type?: string
  limit?: number
  cursor?: string
}


// ============================================================================
// Inspector → UI Messages
// ============================================================================

export type InspectorMessage =
  | { type: 'ready'; inspector_name?: string }
  | { type: 'fetch_artifact'; request_id: string; artifact_id: string }
  | { type: 'cancel_request'; request_id: string }
  | { type: 'get_run_profile'; request_id: string; run_id: string }
  | { type: 'get_artifact_meta'; request_id: string; artifact_id: string }
  | { type: 'subscribe_events'; subscription_id: string; run_ids: string[]; filter?: InspectorEventFilter }
  | { type: 'unsubscribe_events'; subscription_id: string }
  | { type: 'watch_points'; subscription_id: string; series: MetricSeriesKey[]; mode: Extract<MetricPointReadMode, { kind: 'sampled' }> }
  | { type: 'watch_artifacts'; subscription_id: string; filter: InspectorArtifactFilter }
  | { type: 'load_artifacts'; subscription_id: string; request_id: string }
  | { type: 'list_series'; request_id: string; options: MetricSeriesListOptions }
  | { type: 'read_points'; request_id: string; request: MetricPointReadRequest }
  | { type: 'query_events'; request_id: string; run_ids: string[]; filter?: InspectorEventFilter; limit?: number }
  | { type: 'search_artifacts'; request_id: string; filter: InspectorArtifactFilter }
  | ({ type: 'inspector_error' } & InspectorRuntimeFailure)
  | { type: 'inspector_bundle'; bundle_fingerprint: string }
  | { type: 'save_state'; state: Record<string, unknown> }
  | { type: 'clear_state' }

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value)
}

function isString(value: unknown): value is string {
  return typeof value === 'string' && value.length > 0
}

function isOptionalString(value: unknown): value is string | undefined {
  return value === undefined || typeof value === 'string'
}

function isStringArray(value: unknown): value is string[] {
  return Array.isArray(value) && value.every((item) => typeof item === 'string' && item.length > 0)
}

function isOptionalInteger(value: unknown): value is number | undefined {
  return value === undefined || (typeof value === 'number' && Number.isSafeInteger(value))
}

function isOptionalNullableString(value: unknown): value is string | null | undefined {
  return value === undefined || value === null || isString(value)
}

function isNullableString(value: unknown): value is string | null {
  return value === null || isString(value)
}

function isPositiveInteger(value: unknown): value is number {
  return typeof value === 'number' && Number.isSafeInteger(value) && value > 0
}

function isMetricSeriesKey(value: unknown): value is MetricSeriesKey {
  if (!isRecord(value)) return false
  return isString(value.run_id)
    && isNullableString(value.node_id)
    && isString(value.name)
}

function isNodeSelection(value: Record<string, unknown>): boolean {
  if (value.target === undefined) return true
  if (value.node_id !== undefined || !isRecord(value.target)) return false
  try {
    return fromJson(NodeTargetSchema, value.target as JsonValue).target.case !== undefined
  } catch {
    return false
  }
}

function isMetricSeriesListOptions(value: unknown): value is MetricSeriesListOptions {
  if (!isRecord(value)) return false
  return isNodeSelection(value) && isStringArray(value.run_ids)
    && value.run_ids.length <= 1000
    && (value.metric_names === undefined || isStringArray(value.metric_names))
    && isOptionalNullableString(value.node_id)
    && (value.limit === undefined || isPositiveInteger(value.limit))
    && isOptionalString(value.cursor)
}

function isMetricPointReadMode(value: unknown): value is MetricPointReadMode {
  if (!isRecord(value)) return false
  if (value.kind === 'sampled') {
    return value.step === undefined
      && (value.max_points === undefined || isPositiveInteger(value.max_points))
  }
  if (value.kind === 'raw') {
    return (value.limit === undefined || isPositiveInteger(value.limit))
      && (value.step === undefined || (typeof value.step === 'number' && Number.isFinite(value.step)))
      && isOptionalString(value.cursor)
      && (value.direction === undefined || value.direction === 'forward' || value.direction === 'backward')
  }
  return false
}

function isMetricPointReadRequest(value: unknown): value is MetricPointReadRequest {
  return isRecord(value)
    && isMetricSeriesKey(value.series)
    && isMetricPointReadMode(value.mode)
}

function isInspectorEventFilter(value: unknown): value is InspectorEventFilter {
  if (!isRecord(value)) return false
  return isOptionalString(value.event_type)
    && (value.names === undefined || isStringArray(value.names))
    && isOptionalString(value.event_name)
    && isOptionalString(value.node_id)
}

function isInspectorArtifactFilter(value: unknown): value is InspectorArtifactFilter {
  if (!isRecord(value)) return false
  return isNodeSelection(value) && (value.selection === undefined || value.selection === 'page' || value.selection === 'latest_per_run')
    && (value.selection !== 'latest_per_run' || (value.limit === undefined && value.cursor === undefined))
    && (value.run_ids === undefined || isStringArray(value.run_ids))
    && isOptionalString(value.node_id)
    && (value.tags === undefined || isStringArray(value.tags))
    && isOptionalString(value.name_pattern)
    && isOptionalString(value.mime_type)
    && isOptionalInteger(value.limit)
    && isOptionalString(value.cursor)
}

/**
 * Runtime boundary for inspector postMessages. TypeScript types disappear on
 * the wire, so the parent validates the few fields each handler dereferences.
 */
export function parseInspectorMessage(value: unknown): InspectorMessage | null {
  if (!isRecord(value) || typeof value.type !== 'string') return null

  switch (value.type) {
    case 'ready':
      return isOptionalString(value.inspector_name)
        ? value as unknown as InspectorMessage
        : null
    case 'fetch_artifact':
      return isString(value.request_id) && isString(value.artifact_id)
        && value.as_json === undefined
        ? value as unknown as InspectorMessage
        : null
    case 'get_run_profile':
      return isString(value.request_id) && isString(value.run_id) ? value as InspectorMessage : null
    case 'get_artifact_meta':
      return isString(value.request_id) && isString(value.artifact_id)
        ? value as unknown as InspectorMessage
        : null
    case 'cancel_request':
      return isString(value.request_id) ? value as unknown as InspectorMessage : null
    case 'subscribe_events':
      return isString(value.subscription_id) && isStringArray(value.run_ids)
        && (value.filter === undefined || isInspectorEventFilter(value.filter))
        ? value as unknown as InspectorMessage
        : null
    case 'watch_points':
      return isString(value.subscription_id) && Array.isArray(value.series)
        && value.series.length > 0 && value.series.every(isMetricSeriesKey)
        && isMetricPointReadMode(value.mode) && value.mode.kind === 'sampled' && value.max_points === undefined
        && (value.mode.max_points === undefined || (value.mode.max_points >= 2 && value.mode.max_points <= 1000))
        ? value as unknown as InspectorMessage : null
    case 'watch_artifacts':
      return isString(value.subscription_id) && isInspectorArtifactFilter(value.filter) && value.latest === undefined
        ? value as unknown as InspectorMessage : null
    case 'load_artifacts':
      return isString(value.subscription_id) && isString(value.request_id) ? value as unknown as InspectorMessage : null
    case 'unsubscribe_events':
      return isString(value.subscription_id) ? value as unknown as InspectorMessage : null
    case 'list_series':
      return isString(value.request_id) && isMetricSeriesListOptions(value.options)
        ? value as unknown as InspectorMessage
        : null
    case 'read_points':
      return isString(value.request_id) && isMetricPointReadRequest(value.request)
        ? value as unknown as InspectorMessage
        : null
    case 'query_events':
      return isString(value.request_id) && isStringArray(value.run_ids)
        && (value.filter === undefined || isInspectorEventFilter(value.filter))
        && isOptionalInteger(value.limit)
        ? value as unknown as InspectorMessage
        : null
    case 'search_artifacts':
      return isString(value.request_id) && isInspectorArtifactFilter(value.filter)
        ? value as unknown as InspectorMessage
        : null
    case 'inspector_bundle':
      return typeof value.bundle_fingerprint === 'string'
        && /^sha256:[0-9a-f]{64}$/.test(value.bundle_fingerprint)
        ? value as unknown as InspectorMessage : null
    case 'inspector_error':
      return isString(value.message) && isOptionalString(value.stack)
        && typeof value.recoverable === 'boolean'
        && ['runtime', 'uncaught_error', 'unhandled_rejection', 'bridge', 'data', 'load'].includes(String(value.kind))
        ? value as unknown as InspectorMessage
        : null
    case 'save_state':
      return isRecord(value.state) ? value as unknown as InspectorMessage : null
    case 'clear_state':
      return value as unknown as InspectorMessage
    default:
      return null
  }
}

// ============================================================================
// UI → Inspector Messages
// ============================================================================

export interface InspectorInitMessage {
  type: 'init'
  subscription_generation: number
  inspector_id: string
  lab_id: string
  inputs: Record<string, unknown>
  runs: RunContext[]
  saved_state: Record<string, unknown> | null
}

export interface InspectorDataErrorDetails {
  failure?: Failure
  retry_after_ms?: number
  /** Parent-only observation, removed before crossing into the iframe. */
  diagnostic?: InspectorRuntimeFailure
}
export type InspectorMetricUpdate =
  | { type: 'loading' }
  | { type: 'snapshot'; series: MetricPointPage[] }
  | { type: 'point'; series: MetricSeriesKey; point: MetricPoint }
  | ({ type: 'error'; error: string; series?: MetricSeriesKey } & InspectorDataErrorDetails)

export type UIToInspectorMessage =
  | { type: 'run_profile'; request_id: string; profile: Record<string, unknown> | null }
  | InspectorInitMessage
  | { type: 'run_context'; subscription_generation: number; runs: RunContext[] }
  | ({ type: 'series_list'; request_id: string } & MetricSeriesListResult)
  | ({ type: 'point_page'; request_id: string } & MetricPointPage)
  | { type: 'event_query'; request_id: string; events: Event[] }
  | { type: 'artifact_data'; request_id: string; artifact: ArtifactMeta; data: unknown }
  | { type: 'artifact_meta'; request_id: string; artifact: ArtifactMeta }
  | { type: 'artifact_search'; request_id: string; artifacts: ArtifactMeta[]; next_cursor: string | null }
  | { type: 'event'; subscription_id: string; event: Event }
  | { type: 'subscription_handoff'; subscription_id: string; generation: string; ready: boolean; error: string | null }
  | { type: 'metric_watch'; subscription_id: string; update: InspectorMetricUpdate }
  | ({ type: 'artifact_watch'; subscription_id: string; artifacts: ArtifactMeta[]; next_cursor: string | null; loading: boolean; error: string | null } & InspectorDataErrorDetails)
  | { type: 'artifacts_loaded'; request_id: string }
  | { type: 'update_state'; state: Record<string, unknown> }
  | ({ type: 'error'; code: string; message: string; request_id?: string } & InspectorDataErrorDetails)

// ============================================================================
// Hook configuration
// ============================================================================

export interface InspectorMessageHandlerConfig {
  iframeRef: React.RefObject<HTMLIFrameElement>
  inspector: { id: string; inputs?: { artifacts?: string[] } }
  runId: string
  labId: string
  subscribeToEvents: (id: string, runIds: string[], filter: { eventType?: string; names?: string[]; nodeId?: string }, callback: (event: Event) => void) => void
  unsubscribeFromEvents: (id: string) => void
  activeSubscriptionsRef: React.RefObject<Set<string>>
  setIsReady: (ready: boolean) => void
}
