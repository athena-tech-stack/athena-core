import { useAuthStore } from './auth'
import { principalCacheKeyFromToken } from './authIdentity'

export interface AuthSnapshot {
  token: string | null
  generation: number
  session: number
}
export type AuthRecovery =
  | { kind: 'ready'; auth: AuthSnapshot }
  | { kind: 'rejected' | 'superseded' }

export class AuthRecoveryUnavailable extends Error {
  constructor() { super('Authentication recovery is temporarily unavailable. Please retry.') }
}

let generation = 0
let session = 0
let observing = false

export function captureAuth(): AuthSnapshot {
  if (!observing) {
    observing = true
    useAuthStore.subscribe((next, previous) => {
      if (next.token === previous.token && next.logoutVersion === previous.logoutVersion) return
      generation++
      const principal = principalCacheKeyFromToken(previous.token)
      if (next.logoutVersion !== previous.logoutVersion
        || principal === null || principal !== principalCacheKeyFromToken(next.token)) session++
    })
  }
  return { token: useAuthStore.getState().token, generation, session }
}

function newerAuth(expected: AuthSnapshot): AuthRecovery | null {
  const current = captureAuth()
  if (current.generation === expected.generation) return null
  return current.session === expected.session && current.token
    ? { kind: 'ready', auth: current } : { kind: 'superseded' }
}

let pending: { generation: number; promise: Promise<AuthRecovery> } | null = null

/** One recovery owner for HTTP, RPC, streams, and cookie-based sign-in. */
export function recoverAuth(expected: AuthSnapshot = captureAuth()): Promise<AuthRecovery> {
  const newer = newerAuth(expected)
  if (newer) return Promise.resolve(newer)
  if (pending?.generation === expected.generation) return pending.promise
  const promise = refresh(expected)
  pending = { generation: expected.generation, promise }
  void promise.finally(() => {
    if (pending?.promise === promise) pending = null
  }).catch(() => {})
  return promise
}

async function refresh(expected: AuthSnapshot): Promise<AuthRecovery> {
  try {
    const response = await fetch('/api/auth/refresh', {
      method: 'POST', headers: { 'Content-Type': 'application/json' },
      body: '{}', credentials: 'include',
    })
    const newer = newerAuth(expected)
    if (newer) return newer
    if (response.status === 401) {
      // Rejection ends only the matching local session. Explicit user logout
      // owns the server logout request; an outage must never revoke cookies.
      useAuthStore.getState().setToken(null)
      return { kind: 'rejected' }
    }
    if (!response.ok) throw new AuthRecoveryUnavailable()
    const data: unknown = await response.json()
    const afterRead = newerAuth(expected)
    if (afterRead) return afterRead
    const token = data && typeof data === 'object' ? Reflect.get(data, 'access_token') : null
    if (typeof token !== 'string' || !token) throw new AuthRecoveryUnavailable()
    useAuthStore.getState().setToken(token)
    const auth = captureAuth()
    // Cookie sign-in can establish an initial session. Recovery of an existing
    // request must never replay that request under a different account.
    if (expected.token !== null && auth.session !== expected.session) return { kind: 'superseded' }
    return { kind: 'ready', auth }
  } catch {
    const newer = newerAuth(expected)
    if (newer) return newer
    throw new AuthRecoveryUnavailable()
  }
}
