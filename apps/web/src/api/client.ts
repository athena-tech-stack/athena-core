import { parseRetryAfterMs, resolveHttpFailure } from '@athena/frontend/failure'
import { captureAuth, recoverAuth } from '@/stores/authSession'
import type { RunDecision } from './runDecision'
import type { Failure, RunControlReceipt } from '@/types'
import { GrpcWebError } from './grpcWeb'

const API_BASE = '/api'

interface RequestOptions extends RequestInit {
  params?: Record<string, string | number | boolean | undefined>
  requestId?: string
  onPhase?: (phase: 'request' | 'authentication' | 'response_body') => void
}

class ApiError extends Error {
  public readonly failure: Failure

  constructor(
    public status: number,
    public statusText: string,
    public data?: unknown,
    public readonly retryAfterMs?: number,
  ) {
    const failure = resolveHttpFailure(status, statusText, data)
    super(failure.message)
    this.name = 'ApiError'
    this.failure = failure
  }
}

export function apiFailure(error: unknown): Failure | undefined {
  return error instanceof ApiError || error instanceof GrpcWebError ? error.failure : undefined
}

export function formatApiErrorMessage(error: unknown, fallback: string): string {
  const failure = apiFailure(error)
  if (failure) return failure.message
  if (error instanceof Error) {
    const trimmed = error.message.trim()
    if (trimmed.length > 0 && !/^\d{3}\s+[a-z].*$/i.test(trimmed)) {
      return error.message
    }
  }
  return fallback
}

export function apiRetryAfterMs(error: unknown): number | undefined {
  return error instanceof ApiError ? error.retryAfterMs : undefined
}

export function isAmbiguousMutationOutcome(error: unknown): boolean {
  return apiFailure(error)?.certainty === 'unknown'
    || error instanceof TypeError
    || error instanceof SyntaxError
}

export async function apiErrorFromResponse(response: Response): Promise<ApiError> {
  const data = await response.json().catch(() => null)
  return new ApiError(
    response.status,
    response.statusText,
    data,
    parseRetryAfterMs(response.headers.get('Retry-After')),
  )
}

async function request<T>(
  endpoint: string,
  options: RequestOptions = {}
): Promise<T> {
  const { params, requestId, onPhase, ...fetchOptions } = options

  // Build URL with query params
  let url = `${API_BASE}${endpoint}`
  if (params) {
    const searchParams = new URLSearchParams()
    Object.entries(params).forEach(([key, value]) => {
      if (value !== undefined) {
        searchParams.append(key, String(value))
      }
    })
    const queryString = searchParams.toString()
    if (queryString) {
      url += `?${queryString}`
    }
  }

  // Add auth header
  const auth = captureAuth()
  const token = auth.token
  const headers: Record<string, string> = {
    ...(fetchOptions.body !== undefined ? { 'Content-Type': 'application/json' } : {}),
    ...(options.headers as Record<string, string> ?? {}),
    ...(requestId ? { 'X-Request-ID': requestId } : {}),
  }
  if (token) {
    headers['Authorization'] = `Bearer ${token}`
  }

  // Include credentials for auth endpoints so httpOnly cookies are sent/received
  const includeCredentials = endpoint.startsWith('/auth/')

  onPhase?.('request')
  const response = await fetch(url, {
    ...fetchOptions,
    headers,
    ...(includeCredentials && { credentials: 'include' as RequestCredentials }),
  })

  if (!response.ok) {
    // Attempt refresh on 401 (skip for the refresh endpoint itself)
    if (response.status === 401 && !endpoint.startsWith('/auth/refresh')) {
      fetchOptions.signal?.throwIfAborted()
      onPhase?.('authentication')
      const recovery = await recoverAuth(auth)
      fetchOptions.signal?.throwIfAborted()
      if (recovery.kind === 'ready') {
        // Retry with new token
        const newToken = recovery.auth.token
        if (newToken) {
          headers['Authorization'] = `Bearer ${newToken}`
        }
        onPhase?.('request')
        const retryResponse = await fetch(url, {
          ...fetchOptions,
          headers,
          ...(includeCredentials && { credentials: 'include' as RequestCredentials }),
        })
        onPhase?.('response_body')
        if (!retryResponse.ok) {
          throw await apiErrorFromResponse(retryResponse)
        }
        if (retryResponse.status === 204) return null as T
        return retryResponse.json()
      } else {
        onPhase?.('response_body')
        throw await apiErrorFromResponse(response)
      }
    }

    onPhase?.('response_body')
    throw await apiErrorFromResponse(response)
  }

  // Handle 204 No Content
  if (response.status === 204) {
    return null as T
  }

  onPhase?.('response_body')
  return response.json()
}

async function requestForm<T>(
  endpoint: string,
  formData: Record<string, string>
): Promise<T> {
  const url = `${API_BASE}${endpoint}`
  const body = new URLSearchParams(formData)

  const response = await fetch(url, {
    method: 'POST',
    headers: {
      'Content-Type': 'application/x-www-form-urlencoded',
    },
    body,
    credentials: 'include',
  })

  if (!response.ok) {
    throw await apiErrorFromResponse(response)
  }

  return response.json()
}

export const api = {
  get: <T>(endpoint: string, params?: RequestOptions['params'], options?: Pick<RequestOptions, 'signal' | 'requestId' | 'onPhase'>) =>
    request<T>(endpoint, { ...options, method: 'GET', params }),

  post: <T>(endpoint: string, body?: unknown, options?: Pick<RequestOptions, 'signal' | 'requestId' | 'onPhase'>) =>
    request<T>(endpoint, {
      ...options,
      method: 'POST',
      body: body !== undefined ? JSON.stringify(body) : undefined,
    }),

  postForm: <T>(endpoint: string, formData: Record<string, string>) =>
    requestForm<T>(endpoint, formData),

  patch: <T>(endpoint: string, body?: unknown) =>
    request<T>(endpoint, {
      method: 'PATCH',
      body: body !== undefined ? JSON.stringify(body) : undefined,
    }),

  put: <T>(endpoint: string, body?: unknown) =>
    request<T>(endpoint, {
      method: 'PUT',
      body: body !== undefined ? JSON.stringify(body) : undefined,
    }),

  delete: <T>(endpoint: string, params?: RequestOptions['params']) =>
    request<T>(endpoint, { method: 'DELETE', params }),

  deleteJson: <T>(endpoint: string, body: unknown) =>
    request<T>(endpoint, {
      method: 'DELETE',
      body: JSON.stringify(body),
    }),

  approveLoginSession: async (sessionId: string) => {
    const response = await request<{ status: string }>(`/auth/login-session/${sessionId}/approve`, {
      method: 'POST',
    })
    return response
  },

  denyLoginSession: async (sessionId: string) => {
    const response = await request<{ status: string }>(`/auth/login-session/${sessionId}/deny`, {
      method: 'POST',
    })
    return response
  },

  resumeRun: (runId: string, reviewId: string, input?: RunDecision) =>
    request<RunControlReceipt>(`/v1/runs/${runId}/resume`, {
      method: 'POST',
      body: `{"expected_review_id":${JSON.stringify(reviewId)}${input === undefined ? '' : `,"input":${input}`}}`,
    }),

  releaseNodes: (runId: string, reviews: Record<string, string>, input?: RunDecision) =>
    request<RunControlReceipt>(`/v1/runs/${runId}/release-nodes`, {
      method: 'POST',
      body: `{"node_ids":${JSON.stringify(Object.keys(reviews))},"expected_review_ids":${JSON.stringify(reviews)}${input === undefined ? '' : `,"input":${input}`}}`,
    }),
}

export { ApiError }
