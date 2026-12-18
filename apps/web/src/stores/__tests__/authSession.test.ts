import { afterEach, beforeEach, expect, it, vi } from 'vitest'

function token(sub: string, rotation: string) {
  return `header.${btoa(JSON.stringify({sub, rotation}))}.signature`
}
const a = '10000000-0000-4000-8000-000000000001'
const b = '20000000-0000-4000-8000-000000000002'
function deferred<T>() {
  let resolve!: (value: T) => void
  const promise = new Promise<T>(r => { resolve = r })
  return {promise, resolve}
}
async function setup() {
  const {useAuthStore: store} = await import('../auth')
  const auth = await import('../authSession')
  store.getState().setToken(token(a, 'old'))
  return {store, ...auth}
}
beforeEach(() => { vi.resetModules(); localStorage.clear() })
afterEach(() => { vi.restoreAllMocks(); vi.unstubAllGlobals() })

it('shares concurrent recovery for one login generation', async () => {
  const pending = deferred<Response>()
  const fetch = vi.fn().mockReturnValue(pending.promise)
  vi.stubGlobal('fetch', fetch)
  const {recoverAuth, captureAuth, store} = await setup()
  const snapshot = captureAuth()
  const first = recoverAuth(snapshot)
  const second = recoverAuth(snapshot)
  expect(first).toBe(second)
  pending.resolve(Response.json({access_token: token(a, 'new')}))
  expect((await first).kind).toBe('ready')
  expect(store.getState().token).toBe(token(a, 'new'))
  expect(fetch).toHaveBeenCalledOnce()
})

it('uses newer credentials for a late 401 without another refresh', async () => {
  const fetch = vi.fn(); vi.stubGlobal('fetch', fetch)
  const {store, captureAuth, recoverAuth} = await setup()
  const old = captureAuth()
  store.getState().setToken(token(a, 'new'))
  expect(await recoverAuth(old)).toMatchObject({kind:'ready',auth:{token:token(a,'new')}})
  expect(fetch).not.toHaveBeenCalled()
})

it('adopts a cookie account change without replaying the previous account request', async () => {
  vi.stubGlobal('fetch', vi.fn().mockResolvedValue(Response.json({ access_token: token(b, 'cookie') })))
  const { store, recoverAuth } = await setup()
  expect(await recoverAuth()).toEqual({ kind: 'superseded' })
  expect(store.getState().token).toBe(token(b, 'cookie'))
})

it('allows initial cookie sign-in without an existing account request', async () => {
  vi.stubGlobal('fetch', vi.fn().mockResolvedValue(Response.json({ access_token: token(b, 'cookie') })))
  const { store, recoverAuth } = await setup()
  store.getState().setToken(null)
  expect(await recoverAuth()).toMatchObject({ kind: 'ready', auth: { token: token(b, 'cookie') } })
})

it.each([401, 200, 503])('ignores a late %s refresh after an account switch', async status => {
  const pending = deferred<Response>()
  vi.stubGlobal('fetch', vi.fn().mockReturnValue(pending.promise))
  const {store, recoverAuth} = await setup()
  const recovery = recoverAuth()
  store.getState().setToken(token(b, 'login'))
  pending.resolve(Response.json({access_token:token(a,'late')},{status}))
  expect(await recovery).toEqual({kind:'superseded'})
  expect(store.getState().token).toBe(token(b,'login'))
})

it('does not resurrect a login after explicit logout', async () => {
  const pending = deferred<Response>()
  vi.stubGlobal('fetch', vi.fn().mockReturnValueOnce(pending.promise).mockResolvedValue(new Response()))
  const {store, recoverAuth} = await setup()
  const recovery = recoverAuth()
  store.getState().logout()
  pending.resolve(Response.json({access_token:token(a,'late')}))
  expect(await recovery).toEqual({kind:'superseded'})
  expect(store.getState().token).toBeNull()
})

it('invalidates cookie recovery when logout happens while already anonymous', async () => {
  const pending = deferred<Response>()
  vi.stubGlobal('fetch', vi.fn().mockReturnValueOnce(pending.promise).mockResolvedValue(new Response()))
  const {store, recoverAuth} = await setup()
  store.getState().setToken(null)
  const recovery = recoverAuth()
  store.getState().logout()
  pending.resolve(Response.json({access_token:token(a,'late')}))
  expect(await recovery).toEqual({kind:'superseded'})
  expect(store.getState().token).toBeNull()
})

it('does not overwrite a newer rotation when refresh JSON arrives late', async () => {
  const body = deferred<{access_token:string}>()
  vi.stubGlobal('fetch', vi.fn().mockResolvedValue({ok:true,status:200,json:()=>body.promise}))
  const {store, recoverAuth} = await setup()
  const recovery = recoverAuth()
  await Promise.resolve()
  store.getState().setToken(token(a,'newer'))
  body.resolve({access_token:token(a,'older')})
  expect(await recovery).toMatchObject({kind:'ready',auth:{token:token(a,'newer')}})
  expect(store.getState().token).toBe(token(a,'newer'))
})

it.each([429, 503])('preserves login on refresh HTTP %s and permits a later retry', async status => {
  const fetch = vi.fn().mockResolvedValueOnce(new Response('', {status}))
    .mockResolvedValueOnce(Response.json({access_token:token(a,'new')}))
  vi.stubGlobal('fetch', fetch)
  const {store,recoverAuth,AuthRecoveryUnavailable} = await setup()
  await expect(recoverAuth()).rejects.toBeInstanceOf(AuthRecoveryUnavailable)
  expect(store.getState().token).toBe(token(a,'old'))
  expect((await recoverAuth()).kind).toBe('ready')
  expect(fetch).toHaveBeenCalledTimes(2)
})

it('preserves login on network failure and ends it only on refresh rejection', async () => {
  const fetch = vi.fn().mockRejectedValueOnce(new TypeError('offline'))
    .mockResolvedValueOnce(new Response('',{status:401}))
  vi.stubGlobal('fetch', fetch)
  const {store,recoverAuth,AuthRecoveryUnavailable} = await setup()
  await expect(recoverAuth()).rejects.toBeInstanceOf(AuthRecoveryUnavailable)
  expect(store.getState().token).toBe(token(a,'old'))
  expect(await recoverAuth()).toEqual({kind:'rejected'})
  expect(store.getState().token).toBeNull()
  expect(fetch.mock.calls.every(([url])=>url==='/api/auth/refresh')).toBe(true)
})
