import { AuthRecoveryUnavailable } from '@/stores/authSession'
import { ApiError, apiRetryAfterMs } from './client'
import { GrpcWebError } from './grpcWeb'

export function isRetryableReadError(error: unknown): boolean {
  if (error instanceof ApiError) {
    return error.failure.retryable
  }
  if (error instanceof GrpcWebError) {
    return error.failure.retryable
  }
  return error instanceof AuthRecoveryUnavailable || error instanceof TypeError
}

export function retryRead(failureCount: number, error: unknown): boolean {
  return failureCount < 1 && isRetryableReadError(error)
}

/** Respect the producer's cooldown; retain the existing delay for transport failures. */
export function readRetryDelay(attempt: number, error: unknown): number {
  return apiRetryAfterMs(error) ?? Math.min(1000 * 2 ** attempt, 30_000)
}
