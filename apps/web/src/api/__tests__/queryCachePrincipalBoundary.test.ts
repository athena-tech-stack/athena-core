import { QueryClient } from '@tanstack/react-query'
import { afterEach, describe, expect, it, vi } from 'vitest'

import {
  createPrincipalQueryClientBoundary,
  type PrincipalQueryClientBoundary,
  principalCacheKeyFromToken,
} from '@/api/queryCachePrincipalBoundary'
import { useAuthStore } from '@/stores/auth'

const PRINCIPAL_A = '10000000-0000-4000-8000-000000000001'
const PRINCIPAL_B = '20000000-0000-4000-8000-000000000002'
const PRIVATE_QUERY_KEY = ['session-transcript', 'private-agent'] as const

const boundaries: PrincipalQueryClientBoundary[] = []

function jwt(subject: string, rotation: string): string {
  const encode = (value: unknown) => globalThis.btoa(JSON.stringify(value))
    .replace(/\+/g, '-')
    .replace(/\//g, '_')
    .replace(/=+$/g, '')
  return `${encode({ alg: 'none' })}.${encode({ sub: subject, rotation })}.signature`
}

function boundClient(initialToken: string | null): {
  boundary: PrincipalQueryClientBoundary
  queryClient: QueryClient
  clear: ReturnType<typeof vi.spyOn>
} {
  useAuthStore.setState({ token: initialToken })
  const createdClients: QueryClient[] = []
  const boundary = createPrincipalQueryClientBoundary(() => {
    const queryClient = new QueryClient()
    createdClients.push(queryClient)
    return queryClient
  })
  boundaries.push(boundary)
  const queryClient = createdClients[0]
  const clear = vi.spyOn(queryClient, 'clear')
  queryClient.setQueryData(PRIVATE_QUERY_KEY, { content: 'principal-private' })
  return { boundary, queryClient, clear }
}

afterEach(() => {
  while (boundaries.length > 0) boundaries.pop()?.dispose()
  useAuthStore.setState({ token: null })
  useAuthStore.persist.clearStorage()
  vi.unstubAllGlobals()
})

describe('principalCacheKeyFromToken', () => {
  it('accepts only a UUID subject as a non-authoritative cache key', () => {
    expect(principalCacheKeyFromToken(jwt(PRINCIPAL_A, 'one'))).toBe(PRINCIPAL_A)
    expect(principalCacheKeyFromToken(jwt('not-a-uuid', 'one'))).toBeNull()
    expect(principalCacheKeyFromToken('malformed')).toBeNull()
  })
})

describe('createPrincipalQueryClientBoundary', () => {
  it('clears the client on login from the anonymous principal boundary', () => {
    const { boundary, queryClient, clear } = boundClient(null)

    useAuthStore.getState().setToken(jwt(PRINCIPAL_A, 'one'))

    expect(clear).toHaveBeenCalledTimes(1)
    expect(queryClient.getQueryData(PRIVATE_QUERY_KEY)).toBeUndefined()
    expect(boundary.getSnapshot().queryClient).not.toBe(queryClient)
  })

  it('synchronously clears the complete client when principal A becomes B', () => {
    const { boundary, queryClient, clear } = boundClient(jwt(PRINCIPAL_A, 'one'))

    useAuthStore.getState().setToken(jwt(PRINCIPAL_B, 'one'))

    expect(clear).toHaveBeenCalledTimes(1)
    expect(queryClient.getQueryData(PRIVATE_QUERY_KEY)).toBeUndefined()
    expect(boundary.getSnapshot()).toMatchObject({ generation: 1 })
    expect(boundary.getSnapshot().queryClient).not.toBe(queryClient)
  })

  it('isolates writes from a mutation that completes against the retired client', () => {
    const { boundary, queryClient } = boundClient(jwt(PRINCIPAL_A, 'one'))

    useAuthStore.getState().setToken(jwt(PRINCIPAL_B, 'one'))
    queryClient.setQueryData(PRIVATE_QUERY_KEY, { content: 'late-principal-a-write' })

    expect(queryClient.getQueryData(PRIVATE_QUERY_KEY)).toEqual({
      content: 'late-principal-a-write',
    })
    expect(boundary.getSnapshot().queryClient.getQueryData(PRIVATE_QUERY_KEY))
      .toBeUndefined()
  })

  it('synchronously clears the client on logout', () => {
    vi.stubGlobal('fetch', vi.fn().mockResolvedValue(new Response()))
    const { boundary, queryClient, clear } = boundClient(jwt(PRINCIPAL_A, 'one'))

    useAuthStore.getState().logout()

    expect(clear).toHaveBeenCalledTimes(1)
    expect(queryClient.getQueryData(PRIVATE_QUERY_KEY)).toBeUndefined()
    expect(boundary.getSnapshot().queryClient).not.toBe(queryClient)
  })

  it('preserves the client during a valid same-subject token rotation', () => {
    const { boundary, queryClient, clear } = boundClient(jwt(PRINCIPAL_A, 'one'))

    useAuthStore.getState().setToken(jwt(PRINCIPAL_A, 'two'))

    expect(clear).not.toHaveBeenCalled()
    expect(boundary.getSnapshot()).toEqual({ queryClient, generation: 0 })
    expect(queryClient.getQueryData(PRIVATE_QUERY_KEY)).toEqual({
      content: 'principal-private',
    })
  })

  it('clears the client when the replacement token is malformed', () => {
    const { boundary, queryClient, clear } = boundClient(jwt(PRINCIPAL_A, 'one'))

    useAuthStore.getState().setToken('malformed-token')

    expect(clear).toHaveBeenCalledTimes(1)
    expect(queryClient.getQueryData(PRIVATE_QUERY_KEY)).toBeUndefined()
    expect(boundary.getSnapshot().queryClient).not.toBe(queryClient)
  })

  it('routes a cross-tab token change through the same central auth boundary', () => {
    const { boundary, queryClient, clear } = boundClient(jwt(PRINCIPAL_A, 'one'))
    const nextToken = jwt(PRINCIPAL_B, 'one')

    localStorage.setItem('athena-auth', JSON.stringify({
      state: { token: nextToken },
      version: 0,
    }))
    window.dispatchEvent(new StorageEvent('storage', { key: 'athena-auth' }))

    expect(useAuthStore.getState().token).toBe(nextToken)
    expect(clear).toHaveBeenCalledTimes(1)
    expect(queryClient.getQueryData(PRIVATE_QUERY_KEY)).toBeUndefined()
    expect(boundary.getSnapshot().queryClient).not.toBe(queryClient)
  })

  it('reads the latest token without echoing a queued older storage event', () => {
    const { boundary, clear } = boundClient(jwt(PRINCIPAL_A, 'initial'))
    const latest = jwt(PRINCIPAL_A, 'latest')
    const stored = JSON.stringify({ state: { token: latest }, version: 0 })
    localStorage.setItem('athena-auth', stored)
    const setItem = vi.spyOn(Storage.prototype, 'setItem')
    for (const token of [jwt(PRINCIPAL_A, 'older'), latest]) {
      window.dispatchEvent(new StorageEvent('storage', {
        key: 'athena-auth',
        newValue: JSON.stringify({ state: { token }, version: 0 }),
      }))
      expect(useAuthStore.getState().token).toBe(latest)
    }
    expect(localStorage.getItem('athena-auth')).toBe(stored)
    expect(setItem).not.toHaveBeenCalled()
    expect(clear).not.toHaveBeenCalled()
    expect(boundary.getSnapshot().generation).toBe(0)
    setItem.mockRestore()
  })

  it('clears private state when another tab removes the stored login', () => {
    const { clear } = boundClient(jwt(PRINCIPAL_A, 'initial'))
    localStorage.removeItem('athena-auth')
    window.dispatchEvent(new StorageEvent('storage', { key: 'athena-auth' }))
    expect(useAuthStore.getState().token).toBeNull()
    expect(clear).toHaveBeenCalledOnce()
    expect(localStorage.getItem('athena-auth')).toBeNull()
  })
})
