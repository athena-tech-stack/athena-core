import type {
  InspectorDiagnosticFilters, InspectorRequestContext, InspectorRequestPhase, InspectorRuntimeFailure,
} from '@athena/contracts/generated/shared-contracts'

export interface InspectorRequestAttempt {
  requestId?: string
  phase: InspectorRequestPhase
}

export function inspectorRequestOptions(signal: AbortSignal, attempt: InspectorRequestAttempt) {
  return { signal, requestId: attempt.requestId, onPhase: (phase: InspectorRequestPhase) => { attempt.phase = phase } }
}

export type InspectorRequestTiming = Pick<InspectorRequestContext,
  'route' | 'request_id' | 'phase' | 'deadline_ms' | 'queue_elapsed_ms' | 'active_elapsed_ms' | 'attempt'>

export interface InspectorOperation {
  operation: InspectorRequestContext['operation']
  run_ids: string[]
  bridge_request_id?: string
  subscription_id?: string
  artifact_id?: string
  params?: Record<string, unknown>
}

/** Transport facts belong to the actual request, including when consumers share it. */
export class InspectorRequestError extends Error {
  declare readonly cause: unknown
  constructor(readonly timing: InspectorRequestTiming, cause: unknown) {
    super(cause instanceof Error ? cause.message : String(cause))
    Object.defineProperty(this, 'cause', { value: cause, configurable: true })
    this.name = cause instanceof Error ? cause.name : 'Error'
    if (cause instanceof Error) this.stack = cause.stack
  }
}

class InspectorOperationError extends Error {
  declare readonly cause: unknown
  constructor(readonly diagnostic: InspectorRuntimeFailure, cause: unknown) {
    super(cause instanceof Error ? cause.message : String(cause))
    Object.defineProperty(this, 'cause', { value: cause, configurable: true })
    this.name = cause instanceof Error ? cause.name : 'Error'
    if (cause instanceof Error) this.stack = cause.stack
  }
}

export function inspectorErrorCause(error: unknown): unknown {
  while (error instanceof InspectorOperationError || error instanceof InspectorRequestError) error = error.cause
  return error
}

export function inspectorErrorDiagnostic(error: unknown): InspectorRuntimeFailure | undefined {
  return error instanceof InspectorOperationError ? error.diagnostic : undefined
}

const boundedString = (value: string) => Array.from(
  new TextDecoder().decode(new TextEncoder().encode(value)).replace(/\0/g, '\uFFFD'),
).slice(0, 256).join('')

/** Allowlisted query facts only: never session keys, signed URLs, or opaque cursors. */
function boundedFilters(params: Record<string, unknown>): InspectorDiagnosticFilters {
  const filters: InspectorDiagnosticFilters = { truncated: false }
  const series = params.series as Record<string, unknown> | undefined
  const mode = params.mode as Record<string, unknown> | undefined
  for (const key of ['node_id', 'name_pattern', 'mime_type', 'event_name'] as const) {
    const value = params[key] ?? (key === 'node_id' ? series?.node_id : undefined)
    if (typeof value === 'string') {
      filters[key] = boundedString(value)
      filters.truncated ||= filters[key] !== value
    }
  }
  for (const key of ['tags', 'metric_names', 'event_types'] as const) {
    const value = params[key] ?? (key === 'metric_names' && typeof series?.name === 'string' ? [series.name] : undefined)
    if (Array.isArray(value)) {
      const strings = value.filter((item): item is string => typeof item === 'string')
      filters[key] = strings.slice(0, 32).map(boundedString)
      filters.truncated ||= strings.length > 32 || strings.some(item => boundedString(item) !== item)
    }
  }
  for (const key of ['limit', 'max_points'] as const) {
    const value = params[key] ?? mode?.[key]
    if (typeof value === 'number' && Number.isSafeInteger(value) && value >= 0) filters[key] = value
  }
  if (mode?.kind === 'sampled' || mode?.kind === 'raw') filters.mode = mode.kind
  if (mode?.direction === 'forward' || mode?.direction === 'backward') filters.direction = mode.direction
  if ('cursor' in params || (mode && 'cursor' in mode)) filters.has_cursor = Boolean(params.cursor ?? mode?.cursor)
  // Bound encoded bytes as well as field lengths, including escaping and Unicode.
  while (new TextEncoder().encode(JSON.stringify(filters)).byteLength > 4096) {
    filters.truncated = true
    const [key, value] = Object.entries(filters)
      .filter(([, value]) => typeof value === 'string' || Array.isArray(value))
      .sort((a, b) => JSON.stringify(b[1]).length - JSON.stringify(a[1]).length)[0]
    Object.assign(filters, { [key]: Array.isArray(value) ? value.slice(0, -1) : Array.from(value as string).slice(0, Math.floor((value as string).length / 2)).join('') })
  }
  return filters
}

/** One immutable observation per failed operation; render updates reuse this identity. */
export function inspectorOperationError(error: unknown, operation: InspectorOperation): unknown {
  if (error instanceof InspectorOperationError || (error instanceof DOMException && error.name === 'AbortError')) return error
  const timing = error instanceof InspectorRequestError ? error.timing : { phase: 'unknown' as const }
  return new InspectorOperationError({
    kind: 'data', recoverable: true, message: String(error),
    ...(error instanceof Error && error.stack ? { stack: error.stack } : {}),
    run_ids: [...new Set(operation.run_ids)],
    request_context: {
      ...timing,
      failure_id: crypto.randomUUID(), operation: operation.operation,
      ...(operation.bridge_request_id ? { bridge_request_id: boundedString(operation.bridge_request_id) } : {}),
      ...(operation.subscription_id ? { subscription_id: boundedString(operation.subscription_id) } : {}),
      ...(operation.artifact_id ? { artifact_id: operation.artifact_id } : {}),
      ...(operation.params ? { filters: boundedFilters(operation.params) } : {}),
    },
  }, error)
}

export async function observeInspectorOperation<T>(operation: InspectorOperation, read: () => Promise<T>): Promise<T> {
  const start = performance.now()
  let outcome: 'success' | 'failure' | 'cancelled' = 'success'
  try { return await read() } catch (error) {
    outcome = error instanceof DOMException && error.name === 'AbortError' ? 'cancelled' : 'failure'
    throw inspectorOperationError(error, operation)
  } finally {
    recordInspectorMeasurement(start, { route: operation.operation, outcome })
  }
}

/** Handoff has its own deadline; it never consumes a queued request's active time. */
export async function observeInspectorHandoff(read: () => Promise<unknown>): Promise<void> {
  const start = performance.now()
  try { await read() } catch (error) {
    if (error instanceof DOMException && error.name === 'AbortError') throw error
    throw new InspectorRequestError({
      route: 'run-event-handoff', phase: 'handoff', deadline_ms: 5000,
      queue_elapsed_ms: 0, active_elapsed_ms: Math.max(0, Math.round(performance.now() - start)), attempt: 1,
    }, error)
  }
}


const measurementNames: string[] = []
let measurementSequence = 0

/** Bounded native User Timing observations; never include URLs, tokens or data. */
export function recordInspectorMeasurement(start: number, detail: {
  route: string
  outcome: 'success' | 'failure' | 'cancelled'
  phase?: InspectorRequestPhase
  attempt?: number
  request_id?: string
  queue_elapsed_ms?: number
  cache?: 'hit' | 'miss' | 'eviction'
}): void {
  // Embedded test environments need not implement the browser User Timing API.
  if (typeof performance.measure !== 'function') return
  const name = `athena.inspector.${++measurementSequence}`
  performance.measure(name, { start, end: performance.now(), detail })
  measurementNames.push(name)
  if (measurementNames.length > 200) performance.clearMeasures(measurementNames.shift()!)
}
