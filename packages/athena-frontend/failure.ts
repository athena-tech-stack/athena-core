export interface Failure {
  kind: 'invalid_argument' | 'unauthenticated' | 'permission_denied' | 'not_found'
    | 'conflict' | 'failed_precondition' | 'resource_exhausted' | 'unavailable' | 'internal'
  code: string
  message: string
  retryable: boolean
  certainty: 'known' | 'unknown'
}

const FAILURE_KINDS = new Set<string>([
  'invalid_argument', 'unauthenticated', 'permission_denied', 'not_found',
  'conflict', 'failed_precondition', 'resource_exhausted', 'unavailable', 'internal',
])

/** Validate a Failure without changing its producer-owned fields. */
export function parseFailure(failure: unknown): Failure | undefined {
  if (!failure || typeof failure !== 'object') return undefined
  const value = failure as Partial<Failure>
  if (
    typeof value.kind !== 'string'
    || !FAILURE_KINDS.has(value.kind)
    || typeof value.code !== 'string'
    || value.code.length === 0 || value.code.trim() !== value.code
    || typeof value.message !== 'string'
    || value.message.length === 0 || value.message.trim() !== value.message
    || typeof value.retryable !== 'boolean'
    || (value.certainty !== 'known' && value.certainty !== 'unknown')
  ) return undefined
  return value as Failure
}

export function failureFromData(data: unknown): Failure | undefined {
  if (!data || typeof data !== 'object') return undefined
  return parseFailure((data as { failure?: unknown }).failure)
}

/** Resolve an HTTP error response body into a canonical Failure. */
export function resolveHttpFailure(
  status: number,
  statusText: string,
  data?: unknown,
): Failure {
  const canonical = failureFromData(data)
  if (canonical) return canonical
  const unstructuredGatewayFailure = [502, 503, 504].includes(status)
    && !(data && typeof data === 'object' && 'failure' in data)
  if (unstructuredGatewayFailure) {
    return {
      kind: 'unavailable',
      code: 'http_transport_failure',
      message: `Gateway request failed (${status} ${statusText}).`,
      retryable: true,
      certainty: 'unknown',
    }
  }
  return {
    kind: 'internal',
    code: 'invalid_failure_contract',
    message: `Athena returned an invalid error response (${status} ${statusText}).`,
    retryable: false,
    // The request was dispatched, but this response cannot establish its outcome.
    certainty: 'unknown',
  }
}

export function parseRetryAfterMs(
  header: string | null,
  nowMs = Date.now(),
): number | undefined {
  if (header === null) return undefined
  const trimmed = header.trim()
  const delay = /^\d+(?:\.\d+)?$/.test(trimmed)
    ? Number(trimmed) * 1000
    : Date.parse(trimmed) - nowMs
  return Number.isFinite(delay) ? Math.max(0, delay) : undefined
}
