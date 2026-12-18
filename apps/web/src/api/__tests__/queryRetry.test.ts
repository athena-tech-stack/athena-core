import { describe, expect, it } from 'vitest'

import { ApiError, apiErrorFromResponse } from '@/api/client'
import { GrpcWebError } from '@/api/grpcWeb'
import { isRetryableReadError, readRetryDelay, retryRead } from '@/api/queryRetry'

describe('read query retry policy', () => {
  it('obeys the producer-owned retry decision for HTTP failures', () => {
    const retryable = new ApiError(503, 'Service Unavailable', {
      failure: {
        kind: 'unavailable',
        code: 'temporarily_unavailable',
        message: 'request failed',
        retryable: true,
        certainty: 'known',
      },
    })
    const terminal = new ApiError(503, 'Service Unavailable', {
      failure: {
        kind: 'unavailable',
        code: 'maintenance_window',
        message: 'request failed',
        retryable: false,
        certainty: 'known',
      },
    })

    expect(isRetryableReadError(retryable)).toBe(true)
    expect(retryRead(0, retryable)).toBe(true)
    expect(retryRead(1, retryable)).toBe(false)
    expect(isRetryableReadError(terminal)).toBe(false)
  })

  it.each([502, 503, 504])('retries unstructured HTTP %s reads once', async (status) => {
    for (const body of ['', '<html>Gateway unavailable</html>']) {
      const error = await apiErrorFromResponse(new Response(body, { status }))
      expect(error.failure).toMatchObject({ kind: 'unavailable', certainty: 'unknown' })
      expect(retryRead(0, error)).toBe(true)
      expect(retryRead(1, error)).toBe(false)
    }
    const malformed = new ApiError(status, 'Gateway failure', { failure: { message: 'incomplete' } })
    expect(malformed.failure.code).toBe('invalid_failure_contract')
    expect(retryRead(0, malformed)).toBe(false)
  })

  it('obeys canonical gRPC failures and retries synthesized transport failures', () => {
    expect(isRetryableReadError(new GrpcWebError(14, 'offline', new Map(), [], 'transport'))).toBe(true)
    expect(isRetryableReadError(new GrpcWebError(14, 'unavailable', new Map(), [{
      kind: 'failure',
      failure: {
        kind: 'unavailable',
        code: 'temporarily_unavailable',
        message: 'unavailable',
        retryable: true,
        certainty: 'known',
      },
    }]))).toBe(true)
    expect(isRetryableReadError(new GrpcWebError(14, 'unavailable', new Map(), [{
      kind: 'failure',
      failure: {
        kind: 'unavailable',
        code: 'maintenance_window',
        message: 'unavailable',
        retryable: false,
        certainty: 'known',
      },
    }]))).toBe(false)
    expect(isRetryableReadError(new Error('rendering invariant failed'))).toBe(false)
  })

  it('retries fetch network failures', () => {
    expect(isRetryableReadError(new TypeError('Failed to fetch'))).toBe(true)
  })
})

it('uses the server cooldown for automatic HTTP read retries', async () => {
  const error = await apiErrorFromResponse(new Response(JSON.stringify({
    failure: { kind: 'resource_exhausted', code: 'rate_limit_exceeded', message: 'wait', retryable: true, certainty: 'known' },
  }), { status: 429, headers: { 'Retry-After': '60' } }))
  expect(retryRead(0, error)).toBe(true)
  expect(readRetryDelay(0, error)).toBe(60_000)
  expect(readRetryDelay(0, new TypeError('offline'))).toBe(1000)
})
