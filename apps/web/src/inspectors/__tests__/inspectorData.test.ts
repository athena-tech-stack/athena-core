import { afterEach, beforeEach, expect, it, vi } from 'vitest'
import { useAuthStore } from '@/stores/auth'
import { inspectorAuthorityRevision, inspectorData } from '../inspectorData'

const user = '10000000-0000-4000-8000-000000000001'
function token(subject: string, rotation: string) {
  return `header.${btoa(JSON.stringify({ sub: subject, rotation }))}.signature`
}

beforeEach(() => useAuthStore.getState().setToken(token(user, 'initial')))
afterEach(() => {
  useAuthStore.getState().setToken(null)
  vi.unstubAllGlobals()
})

it('preserves in-flight reads and authorized cached bytes across same-user token rotation', async () => {
  const coordinator = inspectorData()
  const revision = inspectorAuthorityRevision()
  let finish!: (response: Response) => void
  const fetch = vi.fn(() => new Promise<Response>(resolve => { finish = resolve }))
  vi.stubGlobal('fetch', fetch)
  const authorize = vi.fn(async () => 'https://storage.test/artifact')
  const signal = new AbortController().signal
  const pending = coordinator.artifact('artifact', signal, authorize)
  await vi.waitFor(() => expect(fetch).toHaveBeenCalledOnce())

  useAuthStore.getState().setToken(token(user, 'rotated'))
  expect(inspectorData()).toBe(coordinator)
  expect(inspectorAuthorityRevision()).toBe(revision)
  finish(new Response('retained'))
  expect(new TextDecoder().decode(await pending)).toBe('retained')
  expect(new TextDecoder().decode(await inspectorData().artifact('artifact', signal, authorize))).toBe('retained')
  expect(fetch).toHaveBeenCalledOnce()
  expect(authorize).toHaveBeenCalledTimes(2)
})

it.each(['account switch', 'logout', 'unknown identity'])('retires data and cancels pending reads on %s', async transition => {
  const coordinator = inspectorData()
  const revision = inspectorAuthorityRevision()
  let downloadSignal!: AbortSignal
  vi.stubGlobal('fetch', vi.fn((url, options) => {
    if (url === '/api/auth/logout') return Promise.resolve(new Response(null, { status: 204 }))
    downloadSignal = options.signal
    return new Promise<Response>(() => {})
  }))
  const pending = coordinator.artifact('artifact', new AbortController().signal, async () => 'https://storage.test/artifact')
  const rejected = expect(pending).rejects.toThrow()
  await vi.waitFor(() => expect(downloadSignal).toBeDefined())

  if (transition === 'logout') useAuthStore.getState().logout()
  else useAuthStore.getState().setToken(transition === 'account switch'
    ? token('20000000-0000-4000-8000-000000000002', 'login') : 'unrecognized-token')

  await rejected
  expect(downloadSignal.aborted).toBe(true)
  expect(inspectorData()).not.toBe(coordinator)
  expect(inspectorAuthorityRevision()).toBeGreaterThan(revision)
})
