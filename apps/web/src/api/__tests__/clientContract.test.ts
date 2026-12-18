import { parseRunDecision } from '../runDecision'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'

function accessToken(rotation: string, sub = '10000000-0000-4000-8000-000000000001') {
  return `header.${btoa(JSON.stringify({ sub, rotation }))}.signature`
}

function response(
  body: unknown,
  options: { ok?: boolean; status?: number; statusText?: string; jsonError?: Error } = {},
) {
  return {
    ok: options.ok ?? true,
    status: options.status ?? 200,
    statusText: options.statusText ?? 'OK',
    headers: new Headers(),
    json: options.jsonError
      ? vi.fn().mockRejectedValue(options.jsonError)
      : vi.fn().mockResolvedValue(body),
  } as Response
}

function failure(
  code: string,
  message: string,
  kind = 'internal',
  retryable = false,
) {
  return {
    failure: {
      kind,
      code,
      message,
      retryable,
      certainty: 'known',
    },
  }
}

async function loadClient() {
  const client = await import('../client')
  const { useAuthStore } = await import('@/stores/auth')
  const recovery = await import('@/stores/authSession')
  return { ...client, ...recovery, useAuthStore }
}

describe('API client contract', () => {
  beforeEach(() => {
    vi.resetModules()
    window.localStorage.clear()
  })

  afterEach(() => {
    vi.restoreAllMocks()
    vi.unstubAllGlobals()
  })

  it.each([
    response({ failure: { message: 'incomplete' } }, { ok: false, status: 409 }),
    response(failure('code', 'message', 'not_a_failure_kind'), { ok: false, status: 409 }),
    response(failure('', 'message'), { ok: false, status: 409 }),
    response(failure('code', ''), { ok: false, status: 409 }),
    response(failure(' code', 'message'), { ok: false, status: 409 }),
  ])('treats an unreadable dispatched response as unknown without retrying', async (reply) => {
    const fetch = vi.fn().mockResolvedValue(reply)
    vi.stubGlobal('fetch', fetch)
    const { api } = await loadClient()

    await expect(api.post('/runs', { idempotency_key: 'launch-1' })).rejects.toMatchObject({
      failure: { code: 'invalid_failure_contract', certainty: 'unknown', retryable: false },
    })
    expect(fetch).toHaveBeenCalledTimes(1)
  })

  it('reports a gateway transport failure without automatically replaying a mutation', async () => {
    const fetch = vi.fn().mockResolvedValue(
      response(null, { ok: false, status: 502, jsonError: new SyntaxError('invalid JSON') }),
    )
    vi.stubGlobal('fetch', fetch)
    const { api } = await loadClient()
    await expect(api.post('/runs', { idempotency_key: 'launch-1' })).rejects.toMatchObject({
      failure: { code: 'http_transport_failure', certainty: 'unknown', retryable: true },
    })
    expect(fetch).toHaveBeenCalledTimes(1)
  })

  it('builds authenticated query requests and accepts cross-tab token updates', async () => {
    const fetch = vi.fn().mockResolvedValue(response({ widgets: ['one'] }))
    vi.stubGlobal('fetch', fetch)
    const { api, useAuthStore } = await loadClient()
    useAuthStore.getState().setToken('token-one')

    await expect(api.get('/widgets', {
      search: 'a b',
      page: 2,
      enabled: false,
      omitted: undefined,
    })).resolves.toEqual({ widgets: ['one'] })

    expect(fetch).toHaveBeenCalledWith('/api/widgets?search=a+b&page=2&enabled=false', {
      method: 'GET',
      headers: {
        Authorization: 'Bearer token-one',
      },
    })
  })

  it('aborts superseded cached reads instead of leaving network requests running', async () => {
    const { QueryClient, QueryObserver } = await import('@tanstack/query-core')
    let pending = 0
    let aborted = 0
    let finish!: () => void
    const fetch = vi.fn((_url: string, options: RequestInit) => new Promise<Response>((resolve, reject) => {
      pending++
      options.signal!.addEventListener('abort', () => {
        pending--
        aborted++
        reject(options.signal!.reason)
      }, { once: true })
      finish = () => { pending--; resolve(Response.json({ id: 'run-1' })) }
    }))
    vi.stubGlobal('fetch', fetch)
    const { api } = await loadClient()
    const cache = new QueryClient({ defaultOptions: { queries: { retry: false, staleTime: Infinity } } })
    const key = ['runs', 'run-1']
    cache.setQueryData(key, { id: 'run-1' })
    const observer = new QueryObserver(cache, {
      queryKey: key,
      queryFn: ({ signal }) => api.get('/v1/runs/run-1', undefined, { signal }),
    })
    const unsubscribe = observer.subscribe(() => {})
    const reads = Array.from({ length: 10 }, () => cache.invalidateQueries({ queryKey: key, exact: true }))
    expect(pending).toBe(1)
    expect(aborted).toBe(9)
    finish()
    await Promise.allSettled(reads)
    expect(pending).toBe(0)
    expect(fetch.mock.calls.every(([url]) => url === '/api/v1/runs/run-1')).toBe(true)
    unsubscribe()
    cache.clear()
  })

  it('shares one refresh request and publishes the replacement token', async () => {
    let completeRefresh: ((value: Response) => void) | undefined
    const fetch = vi.fn().mockReturnValue(new Promise<Response>((resolve) => {
      completeRefresh = resolve
    }))
    vi.stubGlobal('fetch', fetch)
    const { recoverAuth, useAuthStore } = await loadClient()

    const first = recoverAuth()
    const second = recoverAuth()
    completeRefresh?.(response({ access_token: 'fresh-token' }))

    await expect(Promise.all([first, second])).resolves.toEqual([expect.objectContaining({kind: 'ready'}), expect.objectContaining({kind: 'ready'})])
    expect(fetch).toHaveBeenCalledTimes(1)
    expect(fetch).toHaveBeenCalledWith('/api/auth/refresh', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: '{}',
      credentials: 'include',
    })
    expect(useAuthStore.getState().token).toBe('fresh-token')
    expect(JSON.parse(localStorage.getItem('athena-auth')!).state.token).toBe('fresh-token')
  })

  it('distinguishes rejection from malformed success and transport failure', async () => {
    const fetch = vi.fn()
      .mockResolvedValueOnce(response({}, { ok: false, status: 401 }))
      .mockResolvedValueOnce(response({}))
      .mockRejectedValueOnce(new Error('offline'))
    vi.stubGlobal('fetch', fetch)
    const { recoverAuth } = await loadClient()

    await expect(recoverAuth()).resolves.toEqual({ kind: 'rejected' })
    await expect(recoverAuth()).rejects.toThrow('temporarily unavailable')
    await expect(recoverAuth()).rejects.toThrow('temporarily unavailable')
  })

  it('refreshes a 401 once and retries with the replacement bearer token', async () => {
    const fetch = vi.fn()
      .mockResolvedValueOnce(response({ expired: true }, {
        ok: false,
        status: 401,
        statusText: 'Unauthorized',
      }))
      .mockResolvedValueOnce(response({ access_token: accessToken('fresh') }))
      .mockResolvedValueOnce(response({ value: 42 }))
    vi.stubGlobal('fetch', fetch)
    const { api, useAuthStore } = await loadClient()
    useAuthStore.getState().setToken(accessToken('stale'))

    await expect(api.get('/protected')).resolves.toEqual({ value: 42 })
    expect(fetch).toHaveBeenNthCalledWith(3, '/api/protected', {
      method: 'GET',
      headers: {
        Authorization: `Bearer ${accessToken('fresh')}`,
      },
    })
  })

  it('clears authentication without a server logout when refresh rejects the session', async () => {
    window.history.replaceState({}, '', '/login')
    const fetch = vi.fn()
      .mockResolvedValueOnce(response(failure('session_expired', 'expired', 'unauthenticated'), {
        ok: false,
        status: 401,
        statusText: 'Unauthorized',
      }))
      .mockResolvedValueOnce(response({}, { ok: false, status: 401 }))
      .mockResolvedValueOnce(response(null, { status: 204 }))
    vi.stubGlobal('fetch', fetch)
    const { api, useAuthStore } = await loadClient()
    useAuthStore.getState().setToken('expired-token')

    await expect(api.get('/protected')).rejects.toEqual(expect.objectContaining({
      status: 401,
      data: failure('session_expired', 'expired', 'unauthenticated'),
      failure: failure('session_expired', 'expired', 'unauthenticated').failure,
    }))
    expect(useAuthStore.getState().token).toBeNull()
    expect(window.location.pathname).toBe('/login')
    expect(fetch).toHaveBeenCalledTimes(2)
  })

  it('preserves retry errors and handles retry responses without content', async () => {
    const fetch = vi.fn()
      .mockResolvedValueOnce(response(null, { ok: false, status: 401 }))
      .mockResolvedValueOnce(response({ access_token: accessToken('fresh') }))
      .mockResolvedValueOnce(response(null, { status: 204 }))
      .mockResolvedValueOnce(response(null, { ok: false, status: 401 }))
      .mockResolvedValueOnce(response({ access_token: accessToken('newer') }))
      .mockResolvedValueOnce(response({ reason: 'invalid' }, {
        ok: false,
        status: 422,
        statusText: 'Unprocessable Entity',
      }))
    vi.stubGlobal('fetch', fetch)
    const { api } = await loadClient()

    await expect(api.delete('/protected')).resolves.toBeNull()
    await expect(api.get('/invalid')).rejects.toEqual(
      expect.objectContaining({
        name: 'ApiError',
        status: 422,
        statusText: 'Unprocessable Entity',
        data: { reason: 'invalid' },
      }),
    )
  })

  it('returns null for empty success and exposes structured and malformed API errors', async () => {
    const fetch = vi.fn()
      .mockResolvedValueOnce(response(null, { status: 204 }))
      .mockResolvedValueOnce(response({ reason: 'conflict' }, {
        ok: false,
        status: 409,
        statusText: 'Conflict',
      }))
      .mockResolvedValueOnce(response(null, {
        ok: false,
        status: 500,
        statusText: 'Server Error',
        jsonError: new Error('not json'),
      }))
    vi.stubGlobal('fetch', fetch)
    const { api } = await loadClient()

    await expect(api.delete('/empty')).resolves.toBeNull()
    await expect(api.get('/conflict')).rejects.toEqual(
      expect.objectContaining({
        status: 409,
        failure: expect.objectContaining({ code: 'invalid_failure_contract' }),
      }),
    )
    await expect(api.get('/broken')).rejects.toEqual(
      expect.objectContaining({
        status: 500,
        data: null,
        failure: expect.objectContaining({ code: 'invalid_failure_contract' }),
      }),
    )
  })

  it('encodes forms and exposes each canonical verb helper', async () => {
    const fetch = vi.fn().mockResolvedValue(response({ status: 'ok' }))
    vi.stubGlobal('fetch', fetch)
    const { api } = await loadClient()

    await api.postForm('/auth/login', { username: 'user@example.com', password: 'secret' })
    expect(fetch).toHaveBeenNthCalledWith(1, '/api/auth/login', {
      method: 'POST',
      headers: { 'Content-Type': 'application/x-www-form-urlencoded' },
      body: new URLSearchParams({ username: 'user@example.com', password: 'secret' }),
      credentials: 'include',
    })

    await api.post('/items', { name: 'one' })
    await api.post('/items')
    await api.patch('/items/one', { name: 'two' })
    await api.put('/items/one', { name: 'three' })
    await api.delete('/items', { archived: true })
    await api.deleteJson('/items/one', { operation_id: 'op-1' })
    await api.approveLoginSession('login-1')
    await api.denyLoginSession('login-3')
    await api.releaseNodes('run-1', { 'node-1': 'hold-1' })
    const decision = parseRunDecision('{"score":9007199254740993}')
    await api.resumeRun('run-1', 'pause-1')
    await api.resumeRun('run-1', 'pause-1', decision)
    await api.releaseNodes('run-1', { 'node-1': 'hold-1' }, decision)

    expect(fetch.mock.calls.slice(1).map(([url, options]) => [
      url,
      (options as RequestInit).method,
      (options as RequestInit).body,
      ((options as RequestInit).headers as Record<string, string>)['Content-Type'],
    ])).toEqual([
      ['/api/items', 'POST', '{"name":"one"}', 'application/json'],
      ['/api/items', 'POST', undefined, undefined],
      ['/api/items/one', 'PATCH', '{"name":"two"}', 'application/json'],
      ['/api/items/one', 'PUT', '{"name":"three"}', 'application/json'],
      ['/api/items?archived=true', 'DELETE', undefined, undefined],
      ['/api/items/one', 'DELETE', '{"operation_id":"op-1"}', 'application/json'],
      ['/api/auth/login-session/login-1/approve', 'POST', undefined, undefined],
      ['/api/auth/login-session/login-3/deny', 'POST', undefined, undefined],
      ['/api/v1/runs/run-1/release-nodes', 'POST', '{"node_ids":["node-1"],"expected_review_ids":{"node-1":"hold-1"}}', 'application/json'],
      ['/api/v1/runs/run-1/resume', 'POST', '{"expected_review_id":"pause-1"}', 'application/json' ],
      ['/api/v1/runs/run-1/resume', 'POST', '{"expected_review_id":"pause-1","input":{"score":9007199254740993}}', 'application/json'],
      ['/api/v1/runs/run-1/release-nodes', 'POST', '{"node_ids":["node-1"],"expected_review_ids":{"node-1":"hold-1"},"input":{"score":9007199254740993}}', 'application/json'],
    ])
  })

  it('surfaces form response errors with response data', async () => {
    vi.stubGlobal('fetch', vi.fn().mockResolvedValue(response(
      failure('invalid_credentials', 'bad credentials', 'unauthenticated'),
      { ok: false, status: 400, statusText: 'Bad Request' },
    )))
    const { api } = await loadClient()

    await expect(api.postForm('/auth/login', {
      username: 'user@example.com',
      password: 'wrong',
    })).rejects.toEqual(expect.objectContaining({
      status: 400,
      data: failure('invalid_credentials', 'bad credentials', 'unauthenticated'),
      failure: failure('invalid_credentials', 'bad credentials', 'unauthenticated').failure,
    }))
  })

  it('preserves the login when an expired access token encounters a refresh outage', async () => {
    const fetch = vi.fn()
      .mockResolvedValueOnce(response({}, { ok: false, status: 401 }))
      .mockResolvedValueOnce(response({}, { ok: false, status: 503 }))
    vi.stubGlobal('fetch', fetch)
    const { api, useAuthStore, AuthRecoveryUnavailable } = await loadClient()
    useAuthStore.getState().setToken('expired-token')
    await expect(api.get('/protected')).rejects.toBeInstanceOf(AuthRecoveryUnavailable)
    expect(useAuthStore.getState().token).toBe('expired-token')
    expect(fetch).toHaveBeenCalledTimes(2)
  })

  it('does not refresh or replay an old request under a different account', async () => {
    let finish!: (response: Response) => void
    const fetch = vi.fn().mockReturnValue(new Promise<Response>(resolve => { finish = resolve }))
    vi.stubGlobal('fetch', fetch)
    const { api, useAuthStore } = await loadClient()
    useAuthStore.getState().setToken('account-a')
    const pending = api.get('/protected')
    useAuthStore.getState().setToken('account-b')
    finish(response({}, { ok: false, status: 401 }))
    await expect(pending).rejects.toMatchObject({ status: 401 })
    expect(useAuthStore.getState().token).toBe('account-b')
    expect(fetch).toHaveBeenCalledOnce()
  })

  it('does not replay a mutation when the refresh cookie belongs to another account', async () => {
    const replacement = accessToken('cookie', '20000000-0000-4000-8000-000000000002')
    const fetch = vi.fn()
      .mockResolvedValueOnce(response({}, { ok: false, status: 401 }))
      .mockResolvedValueOnce(response({ access_token: replacement }))
    vi.stubGlobal('fetch', fetch)
    const { api, useAuthStore } = await loadClient()
    useAuthStore.getState().setToken(accessToken('expired'))
    await expect(api.post('/protected', { action: 'update' })).rejects.toMatchObject({ status: 401 })
    expect(useAuthStore.getState().token).toBe(replacement)
    expect(fetch.mock.calls.map(([url]) => url)).toEqual(['/api/protected', '/api/auth/refresh'])
  })

  it('preserves credentials: include when retrying an /auth/ request after 401 refresh', async () => {
    const refreshed = accessToken('refreshed')
    const fetch = vi.fn()
      .mockResolvedValueOnce(response({}, { ok: false, status: 401 }))
      .mockResolvedValueOnce(response({ access_token: refreshed }))
      .mockResolvedValueOnce(response({ status: 'approved' }))
    vi.stubGlobal('fetch', fetch)
    const { api, useAuthStore } = await loadClient()
    useAuthStore.getState().setToken(accessToken('expired'))

    await expect(api.approveLoginSession('session-1')).resolves.toEqual({ status: 'approved' })

    expect(fetch).toHaveBeenCalledTimes(3)
    expect(fetch.mock.calls[0]).toEqual([
      '/api/auth/login-session/session-1/approve',
      expect.objectContaining({ credentials: 'include' }),
    ])
    expect(fetch.mock.calls[2]).toEqual([
      '/api/auth/login-session/session-1/approve',
      expect.objectContaining({
        credentials: 'include',
        headers: expect.objectContaining({
          Authorization: `Bearer ${refreshed}`,
        }),
      }),
    ])
  })

})
