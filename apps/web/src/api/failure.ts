import {
  failureFromData,
  parseFailure,
  parseRetryAfterMs,
  resolveHttpFailure,
  type Failure,
} from '@athena/frontend/failure'
import { FailureKind, FailureCertainty, type Failure as ProtoFailure } from '@/api/generated/proto/athena/common/v1/errors_pb'

export { failureFromData, parseFailure, parseRetryAfterMs, resolveHttpFailure }
export type { Failure }

function canonicalFailureKind(value: FailureKind): Failure['kind'] | null {
  switch (value) {
    case FailureKind.INVALID_ARGUMENT:
      return 'invalid_argument'
    case FailureKind.UNAUTHENTICATED:
      return 'unauthenticated'
    case FailureKind.PERMISSION_DENIED:
      return 'permission_denied'
    case FailureKind.NOT_FOUND:
      return 'not_found'
    case FailureKind.CONFLICT:
      return 'conflict'
    case FailureKind.FAILED_PRECONDITION:
      return 'failed_precondition'
    case FailureKind.RESOURCE_EXHAUSTED:
      return 'resource_exhausted'
    case FailureKind.UNAVAILABLE:
      return 'unavailable'
    case FailureKind.INTERNAL:
      return 'internal'
    default:
      return null
  }
}

function canonicalFailureCertainty(
  value: FailureCertainty,
): Failure['certainty'] | null {
  switch (value) {
    case FailureCertainty.KNOWN:
      return 'known'
    case FailureCertainty.UNKNOWN:
      return 'unknown'
    default:
      return null
  }
}

export function protoFailure(
  value: ProtoFailure | undefined,
): Failure | undefined {
  if (!value) return undefined
  return parseFailure({
    kind: canonicalFailureKind(value.kind),
    code: value.code,
    message: value.message,
    retryable: value.retryable,
    certainty: canonicalFailureCertainty(value.certainty),
  })
}
