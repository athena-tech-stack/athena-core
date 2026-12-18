import { apiFailure, apiRetryAfterMs } from '@/api/client'
import type { InspectorDataErrorDetails } from '@/types/inspector'
import { inspectorErrorCause, inspectorErrorDiagnostic } from './requestDiagnostics'

export function inspectorDataError(error: unknown): InspectorDataErrorDetails {
  const cause = inspectorErrorCause(error)
  return { failure: apiFailure(cause), retry_after_ms: apiRetryAfterMs(cause), diagnostic: inspectorErrorDiagnostic(error) }
}
