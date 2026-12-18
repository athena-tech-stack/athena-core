import { act, renderHook, waitFor } from '@testing-library/react'
import { create, fromBinary, toBinary } from '@bufbuild/protobuf'
import { afterEach, describe, expect, it, vi } from 'vitest'
import { useGrpcStream } from '../useGrpcStream'
import { AgentService } from '@/api/generated/proto/athena/session/v1/session_service_pb'
import { WatchAgentRequestSchema, WatchAgentResponseSchema } from '@/api/generated/proto/athena/session/v1/stream_pb'
import { FailureCertainty, FailureKind, FailureSchema } from '@/api/generated/proto/athena/common/v1/errors_pb'
import { StatusSchema } from '@/api/generated/proto/google/rpc/status_pb'

const { recoverAuth } = vi.hoisted(() => ({ recoverAuth: vi.fn() }))
vi.mock('@/stores/authSession', () => ({
  captureAuth: () => ({ token: 'token', generation: 0, session: 0 }), recoverAuth,
}))

function frame(flags: number, payload: Uint8Array) {
  const bytes = new Uint8Array(payload.length + 5)
  bytes[0] = flags
  new DataView(bytes.buffer).setUint32(1, payload.length)
  bytes.set(payload, 5)
  return bytes
}

function connection() {
  let controller!: ReadableStreamDefaultController<Uint8Array>
  const body = new ReadableStream<Uint8Array>({ start(value) { controller = value } })
  return {
    response: new Response(body, { headers: { 'content-type': 'application/grpc-web+proto' } }),
    send(token: string) {
      controller.enqueue(frame(0, toBinary(WatchAgentResponseSchema, create(WatchAgentResponseSchema, { resumeToken: token }))))
    },
    close(code = 0) {
      let trailers = `grpc-status: ${code}\r\n`
      if (code === 14) {
        const details = toBinary(StatusSchema, create(StatusSchema, {
          code, message: 'Watch unavailable', details: [{
            typeUrl: 'type.googleapis.com/athena.common.v1.Failure',
            value: toBinary(FailureSchema, create(FailureSchema, {
              kind: FailureKind.UNAVAILABLE, code: 'watch_unavailable', message: 'Watch unavailable',
              certainty: FailureCertainty.KNOWN, retryable: true,
            })),
          }],
        }))
        trailers += `grpc-status-details-bin: ${btoa(String.fromCharCode(...details))}\r\n`
      }
      controller.enqueue(frame(0x80, new TextEncoder().encode(trailers)))
      controller.close()
    },
  }
}

const method = AgentService.method.watchAgent
const request = (agentId: string) => ({ agentId })

afterEach(() => {
  vi.useRealTimers()
  vi.unstubAllGlobals()
  vi.restoreAllMocks()
  recoverAuth.mockReset()
})

describe('useGrpcStream', () => {
  it('uses generated RPC descriptors and applies asynchronous updates in wire order', async () => {
    const stream = connection()
    const fetch = vi.fn().mockResolvedValue(stream.response)
    vi.stubGlobal('fetch', fetch)
    const applied: string[] = []
    let finish!: () => void
    const pending = new Promise<void>((resolve) => { finish = resolve })
    const onMessage = vi.fn(async ({ resumeToken }: { resumeToken: string }) => {
      if (resumeToken === 'first') await pending
      applied.push(resumeToken)
    })
    const onOpen = vi.fn()
    const { unmount } = renderHook(() => useGrpcStream({ method, scopeKey: 'agent-1', request, onMessage, onOpen }))
    await waitFor(() => expect(fetch).toHaveBeenCalledOnce())
    expect(fetch.mock.calls[0][0]).toBe('/athena.session.v1.AgentService/WatchAgent')
    act(() => { stream.send('first'); stream.send('second') })
    await waitFor(() => expect(onMessage).toHaveBeenCalledOnce())
    expect(onOpen).toHaveBeenCalledExactlyOnceWith('agent-1')
    expect(applied).toEqual([])
    await act(async () => finish())
    await waitFor(() => expect(applied).toEqual(['first', 'second']))
    unmount()
  })

  it('reads the latest domain cursor on reconnect without restarting when the cursor changes', async () => {
    const first = connection()
    const second = connection()
    const fetch = vi.fn().mockResolvedValueOnce(first.response).mockResolvedValueOnce(second.response)
    vi.stubGlobal('fetch', fetch)
    const { result, rerender, unmount } = renderHook(({ cursor }) => useGrpcStream({
      method, scopeKey: 'agent-1', request: (agentId) => ({ agentId, resumeToken: cursor }), onMessage: vi.fn(),
    }), { initialProps: { cursor: 'snapshot' } })
    await waitFor(() => expect(fetch).toHaveBeenCalledOnce())
    rerender({ cursor: 'live-cursor' })
    expect(fetch).toHaveBeenCalledOnce()
    act(() => result.current.reconnect())
    await waitFor(() => expect(fetch).toHaveBeenCalledTimes(2))
    expect(fetch.mock.calls[0][1].signal.aborted).toBe(true)
    const bytes = fetch.mock.calls[1][1].body as Uint8Array
    expect(fromBinary(WatchAgentRequestSchema, bytes.subarray(5))).toMatchObject({ agentId: 'agent-1', resumeToken: 'live-cursor' })
    unmount()
  })

  it('ignores queued old-scope messages and cancels pending work on unmount', async () => {
    const first = connection()
    const second = connection()
    const fetch = vi.fn().mockResolvedValueOnce(first.response).mockResolvedValueOnce(second.response)
    vi.stubGlobal('fetch', fetch)
    const onMessage = vi.fn()
    const { rerender, unmount } = renderHook(({ scopeKey }) => useGrpcStream({ method, scopeKey, request, onMessage }), {
      initialProps: { scopeKey: 'agent-1' },
    })
    await waitFor(() => expect(fetch).toHaveBeenCalledOnce())
    rerender({ scopeKey: 'agent-2' })
    await waitFor(() => expect(fetch).toHaveBeenCalledTimes(2))
    await act(async () => { first.send('stale'); second.send('current') })
    await waitFor(() => expect(onMessage).toHaveBeenCalledOnce())
    expect(onMessage.mock.calls[0][0].resumeToken).toBe('current')
    expect(onMessage.mock.calls[0][1]).toBe('agent-2')
    unmount()
    expect(fetch.mock.calls[1][1].signal.aborted).toBe(true)
    await act(async () => second.send('after-unmount'))
    expect(onMessage).toHaveBeenCalledOnce()
  })

  it('does not deliver a queued second update after cancellation during an asynchronous first update', async () => {
    const stream = connection()
    vi.stubGlobal('fetch', vi.fn().mockResolvedValue(stream.response))
    let finish!: () => void
    const pending = new Promise<void>((resolve) => { finish = resolve })
    const onMessage = vi.fn(() => pending)
    const { unmount } = renderHook(() => useGrpcStream({ method, scopeKey: 'agent-1', request, onMessage }))
    act(() => { stream.send('first'); stream.send('second') })
    await waitFor(() => expect(onMessage).toHaveBeenCalledOnce())
    unmount()
    await act(async () => finish())
    expect(onMessage).toHaveBeenCalledOnce()
  })

  it.each([0, 14])('reconnects after stream completion/status %s and repeats the subscription acknowledgement', async (code) => {
    const first = connection()
    const second = connection()
    const fetch = vi.fn().mockResolvedValueOnce(first.response).mockResolvedValueOnce(second.response)
    vi.stubGlobal('fetch', fetch)
    const onOpen = vi.fn()
    const { unmount } = renderHook(() => useGrpcStream({ method, scopeKey: 'agent-1', request,
      onMessage: vi.fn(), onOpen, initialRetryDelay: 1, maxRetryDelay: 1,
    }))
    act(() => first.send('connected'))
    await waitFor(() => expect(onOpen).toHaveBeenCalledOnce())
    act(() => first.close(code))
    await waitFor(() => expect(fetch).toHaveBeenCalledTimes(2))
    act(() => second.send('reconnected'))
    await waitFor(() => expect(onOpen).toHaveBeenCalledTimes(2))
    unmount()
  })

  it('stops retrying after authorization is revoked', async () => {
    const stream = connection()
    const fetch = vi.fn().mockResolvedValue(stream.response)
    vi.stubGlobal('fetch', fetch)
    const { result, unmount } = renderHook(() => useGrpcStream({ method, scopeKey: 'agent-1', request,
      onMessage: vi.fn(), initialRetryDelay: 1, maxRetryDelay: 1,
    }))
    act(() => { stream.send('connected'); stream.close(7) })
    await waitFor(() => expect(result.current.error).not.toBeNull())
    expect(fetch).toHaveBeenCalledOnce()
    expect(result.current.isConnected).toBe(false)
    unmount()
  })

  it('recovers authentication through the shared transport before acknowledging a connection', async () => {
    const stream = connection()
    const fetch = vi.fn().mockResolvedValueOnce(new Response('', { status: 401 })).mockResolvedValueOnce(stream.response)
    vi.stubGlobal('fetch', fetch)
    recoverAuth.mockResolvedValue({ kind: 'ready', auth: { token: 'fresh-token', generation: 1, session: 0 } })
    const onOpen = vi.fn()
    const { unmount } = renderHook(() => useGrpcStream({ method, scopeKey: 'agent-1', request, onMessage: vi.fn(), onOpen }))
    await waitFor(() => expect(fetch).toHaveBeenCalledTimes(2))
    expect(onOpen).not.toHaveBeenCalled()
    act(() => stream.send('connected'))
    await waitFor(() => expect(onOpen).toHaveBeenCalledOnce())
    expect(recoverAuth).toHaveBeenCalledOnce()
    unmount()
  })

  it('does not connect without an enabled scope', () => {
    const fetch = vi.fn()
    vi.stubGlobal('fetch', fetch)
    const { rerender, unmount } = renderHook(({ scopeKey, enabled }) => useGrpcStream({ method, scopeKey, enabled, request, onMessage: vi.fn() }), {
      initialProps: { scopeKey: null as string | null, enabled: true },
    })
    rerender({ scopeKey: 'agent-1', enabled: false })
    expect(fetch).not.toHaveBeenCalled()
    unmount()
  })
})
