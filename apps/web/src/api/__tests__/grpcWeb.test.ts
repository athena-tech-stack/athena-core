import { AuthRecoveryUnavailable } from '@/stores/authSession'
import { create, fromBinary, toBinary } from '@bufbuild/protobuf'
import { afterEach, describe, expect, it, vi } from 'vitest'

import { ApiError } from '../client'
import { grpcWebServerStream, grpcWebUnary, GrpcWebError } from '../grpcWeb'
import { retryRead } from '../queryRetry'
import {
  CursorFailureReason,
  CursorFailureSchema,
  FailureCertainty,
  FailureKind,
  FailureSchema,
} from '@/api/generated/proto/athena/common/v1/errors_pb'
import {
  ImportRunProfilesResponseSchema,
  ListRunProfilesResponseSchema,
  RunProfileService,
  RunService,
} from '@/api/generated/proto/athena/run/v1/run_service_pb'
import { WatchRunsResponseSchema } from '@/api/generated/proto/athena/run/v1/run_pb'
import { AgentMessageReceiptSchema } from '@/api/generated/proto/athena/session/v1/agent_pb'
import {
  AgentService,
  SendMessageRequestSchema,
} from '@/api/generated/proto/athena/session/v1/session_service_pb'
import { BadRequestSchema } from '@/api/generated/proto/google/rpc/error_details_pb'
import { StatusSchema } from '@/api/generated/proto/google/rpc/status_pb'
import { useAuthStore } from '@/stores/auth'

function frame(flags: number, payload: Uint8Array): Uint8Array {
  const value = new Uint8Array(payload.length + 5)
  value[0] = flags
  new DataView(value.buffer).setUint32(1, payload.length, false)
  value.set(payload, 5)
  return value
}

function combine(...values: Uint8Array[]): Uint8Array {
  const length = values.reduce((total, value) => total + value.length, 0)
  const combined = new Uint8Array(length)
  let offset = 0
  for (const value of values) {
    combined.set(value, offset)
    offset += value.length
  }
  return combined
}

function base64(bytes: Uint8Array): string {
  let binary = ''
  for (const byte of bytes) binary += String.fromCharCode(byte)
  return btoa(binary).replace(/=+$/, '')
}

function trailer(
  code = 0,
  message?: string,
  statusDetails?: Uint8Array,
  extraMetadata: Readonly<Record<string, string>> = {},
): Uint8Array {
  const text = [
    `grpc-status: ${code}`,
    ...(message ? [`grpc-message: ${message}`] : []),
    ...(statusDetails ? [`grpc-status-details-bin: ${base64(statusDetails)}`] : []),
    ...Object.entries(extraMetadata).map(([key, value]) => `${key}: ${value}`),
    '',
  ].join('\r\n')
  return frame(0x80, new TextEncoder().encode(text))
}

function response(...frames: Uint8Array[]): Response {
  return new Response(combine(...frames), {
    status: 200,
    headers: { 'content-type': 'application/grpc-web+proto' },
  })
}

describe('canonical gRPC-Web transport', () => {
  afterEach(() => {
    useAuthStore.setState({ token: null })
    vi.unstubAllGlobals()
    vi.restoreAllMocks()
  })

  it('derives the canonical unary path from generated descriptors', async () => {
    useAuthStore.setState({ token: 'access-token' })
    const output = create(ListRunProfilesResponseSchema, {
      profiles: [{ profileId: 'profile-1', name: 'Fast' }],
    })
    const fetchMock = vi.fn().mockResolvedValue(response(
      frame(0, toBinary(ListRunProfilesResponseSchema, output)),
      trailer(),
    ))
    vi.stubGlobal('fetch', fetchMock)

    const result = await grpcWebUnary(
      RunProfileService.method.listRunProfiles,
      { labId: 'lab-1' },
    )

    expect(result.profiles[0]?.profileId).toBe('profile-1')
    const [path, init] = fetchMock.mock.calls[0] as [string, RequestInit]
    expect(path).toBe('/athena.run.v1.RunProfileService/ListRunProfiles')
    expect(new Headers(init.headers).get('authorization')).toBe('Bearer access-token')
    expect(new Headers(init.headers).get('content-type')).toBe('application/grpc-web+proto')
  })

  it('uses the generated atomic Run Profile import method', async () => {
    const output = create(ImportRunProfilesResponseSchema, { profiles: [] })
    const fetchMock = vi.fn().mockResolvedValue(response(
      frame(0, toBinary(ImportRunProfilesResponseSchema, output)),
      trailer(),
    ))
    vi.stubGlobal('fetch', fetchMock)

    await grpcWebUnary(
      RunProfileService.method.importRunProfiles,
      { labId: 'lab-1', profiles: [] },
    )

    const [path] = fetchMock.mock.calls[0] as [string, RequestInit]
    expect(path).toBe('/athena.run.v1.RunProfileService/ImportRunProfiles')
  })

  it('uses the generated canonical Agent service and preserves the mutation key', async () => {
    const acceptedAt = {
      seconds: 1_900_000_000n,
      nanos: 123_456_000,
    }
    const output = create(AgentMessageReceiptSchema, {
      id: '0198e824-a645-7d96-aecf-95600f8c80c9',
      agentId: '0198e824-99af-7aa4-a198-c9bc73942adc',
      acceptedAt,
    })
    const fetchMock = vi.fn().mockResolvedValue(response(
      frame(0, toBinary(AgentMessageReceiptSchema, output)),
      trailer(),
    ))
    vi.stubGlobal('fetch', fetchMock)

    const receipt = await grpcWebUnary(
      AgentService.method.sendMessage,
      {
        agentId: output.agentId,
        text: '  preserve this exact message\n',
        idempotencyKey: 'turn:candidate:7',
      },
    )

    expect(receipt).toEqual(output)
    const [path, init] = fetchMock.mock.calls[0] as [string, RequestInit]
    expect(path).toBe('/athena.session.v1.AgentService/SendMessage')
    expect(init.body).toBeInstanceOf(Uint8Array)
    const requestFrame = init.body as Uint8Array
    const request = fromBinary(SendMessageRequestSchema, requestFrame.slice(5))
    expect(request.text).toBe('  preserve this exact message\n')
    expect(request.idempotencyKey).toBe('turn:candidate:7')
  })

  it('cancels the HTTP body when a watch consumer stops before stream completion', async () => {
    const cancel = vi.fn()
    const body = new ReadableStream<Uint8Array>({
      start(controller) {
        controller.enqueue(frame(0, toBinary(WatchRunsResponseSchema, create(WatchRunsResponseSchema))))
      },
      cancel,
    })
    vi.stubGlobal('fetch', vi.fn().mockResolvedValue(new Response(body)))
    const watch = grpcWebServerStream(RunService.method.watchRuns, { runIds: ['run-1'] })
    await watch.next()
    await watch.return(undefined)
    expect(cancel).toHaveBeenCalledOnce()
    expect(body.locked).toBe(false)
  })

  it('decodes server-streaming messages when frames cross network chunks', async () => {
    const first = create(WatchRunsResponseSchema, {
      update: {
        case: 'snapshotComplete',
        value: {},
      },
    })
    const second = create(WatchRunsResponseSchema, {
      update: {
        case: 'runDeleted',
        value: { runId: 'run-1' },
      },
    })
    const bytes = combine(
      frame(0, toBinary(WatchRunsResponseSchema, first)),
      frame(0, toBinary(WatchRunsResponseSchema, second)),
      trailer(),
    )
    const body = new ReadableStream<Uint8Array>({
      start(controller) {
        controller.enqueue(bytes.slice(0, 3))
        controller.enqueue(bytes.slice(3, 11))
        controller.enqueue(bytes.slice(11))
        controller.close()
      },
    })
    vi.stubGlobal('fetch', vi.fn().mockResolvedValue(new Response(body, { status: 200 })))

    const updates = []
    for await (const update of grpcWebServerStream(
      RunService.method.watchRuns,
      { runIds: ['run-1'] },
    )) {
      updates.push(update.update.case)
    }

    expect(updates).toEqual(['snapshotComplete', 'runDeleted'])
  })

  it('rejects nonzero status trailers that omit the canonical Failure', async () => {
    vi.stubGlobal('fetch', vi.fn().mockResolvedValue(response(
      trailer(3, 'invalid%20profile'),
    )))

    await expect(grpcWebUnary(
      RunProfileService.method.listRunProfiles,
      { labId: 'bad' },
    )).rejects.toEqual(expect.objectContaining<Partial<GrpcWebError>>({
      code: 13,
      failureKind: 'protocol',
      message: 'gRPC error response omitted a valid canonical Failure',
      failure: {
        kind: 'internal',
        code: 'grpc_protocol_failure',
        message: 'gRPC error response omitted a valid canonical Failure',
        retryable: false,
        certainty: 'unknown',
      },
    }))
  })

  it('preserves rate-limit metadata for existing read retries and stream reconnection', async () => {
    const message = 'Rate limit exceeded: 6000 per 1 minute'
    const failure = create(FailureSchema, {
      kind: FailureKind.RESOURCE_EXHAUSTED, code: 'rate_limit_exceeded', message,
      retryable: true, certainty: FailureCertainty.KNOWN,
    })
    const details = toBinary(StatusSchema, create(StatusSchema, {
      code: 8, message, details: [{
        typeUrl: 'type.googleapis.com/athena.common.v1.Failure',
        value: toBinary(FailureSchema, failure),
      }],
    }))
    const fetchMock = vi.fn().mockImplementation(() => Promise.resolve(response(
      trailer(8, message, details),
    )))
    vi.stubGlobal('fetch', fetchMock)
    const unaryError = await grpcWebUnary(
      RunProfileService.method.listRunProfiles, { labId: 'lab-1' },
    ).catch((error: unknown) => error)
    expect(unaryError).toMatchObject({
      code: 8, failureKind: 'status', failure: {
        kind: 'resource_exhausted', code: 'rate_limit_exceeded', message,
        retryable: true, certainty: 'known',
      },
    })
    expect(retryRead(0, unaryError)).toBe(true)
    expect(retryRead(1, unaryError)).toBe(false)

    const stream = grpcWebServerStream(RunService.method.watchRuns, { runIds: ['run-1'] })
    await expect(stream.next()).rejects.toMatchObject({
      code: 8, failureKind: 'status', failure: { retryable: true, certainty: 'known' },
    })
    expect(fetchMock).toHaveBeenCalledTimes(2)
  })

  it.each([
    { name: 'empty code', code: '', message: 'provider failed', valid: false },
    { name: 'empty message', code: 'provider_error', message: '', valid: false },
    { name: 'padded code', code: ' provider_error', message: 'provider failed', valid: false },
    { name: 'padded message', code: 'provider_error', message: 'provider failed\t', valid: false },
    { name: 'interior whitespace', code: 'provider_error', message: 'provider failed\n  detail', valid: true },
  ])('applies the same failure text rules to HTTP and gRPC: $name', async ({ code, message, valid }) => {
    const canonical = {
      kind: 'unavailable', code, message, retryable: true, certainty: 'known',
    }
    const httpError = new ApiError(503, 'Service Unavailable', { failure: canonical })
    const failure = create(FailureSchema, {
      ...canonical,
      kind: FailureKind.UNAVAILABLE,
      certainty: FailureCertainty.KNOWN,
    })
    const details = toBinary(StatusSchema, create(StatusSchema, {
      code: 14, message, details: [{
        typeUrl: 'type.googleapis.com/athena.common.v1.Failure',
        value: toBinary(FailureSchema, failure),
      }],
    }))
    vi.stubGlobal('fetch', vi.fn().mockResolvedValue(response(
      trailer(14, encodeURIComponent(message), details),
    )))
    const grpcError = await grpcWebUnary(
      RunProfileService.method.listRunProfiles, { labId: 'lab-1' },
    ).catch((error: unknown) => error)

    if (valid) {
      expect(httpError.failure).toEqual(canonical)
      expect(grpcError).toMatchObject({ failureKind: 'status', failure: canonical })
    } else {
      expect(httpError.failure).toMatchObject({
        code: 'invalid_failure_contract', retryable: false, certainty: 'unknown',
      })
      expect(grpcError).toMatchObject({
        failureKind: 'protocol',
        failure: { code: 'grpc_protocol_failure', retryable: false, certainty: 'unknown' },
      })
    }
  })

  it('decodes governed structured status details without exposing opaque or sensitive bytes', async () => {
    const failure = toBinary(FailureSchema, create(FailureSchema, {
      kind: FailureKind.FAILED_PRECONDITION,
      code: 'AGENT_CLOSED',
      message: 'Agent is closed',
      retryable: false,
      certainty: FailureCertainty.KNOWN,
    }))
    const badRequest = toBinary(BadRequestSchema, create(BadRequestSchema, {
      fieldViolations: [
        { field: 'agent_id', description: 'must be active' },
        { field: 'text', description: 'must be non-empty' },
      ],
    }))
    const cursorFailure = toBinary(CursorFailureSchema, create(CursorFailureSchema, {
      reason: CursorFailureReason.SCOPE_MISMATCH,
    }))
    const status = toBinary(StatusSchema, create(StatusSchema, {
      code: 9,
      message: 'Agent is closed',
      details: [
        {
          typeUrl: 'type.googleapis.com/athena.common.v1.Failure',
          value: failure,
        },
        {
          typeUrl: 'type.googleapis.com/google.rpc.BadRequest',
          value: badRequest,
        },
        {
          typeUrl: 'type.googleapis.com/athena.common.v1.CursorFailure',
          value: cursorFailure,
        },
        {
          typeUrl: 'type.googleapis.com/internal.AuthorizationTrace',
          value: new Uint8Array([1, 2, 3]),
        },
      ],
    }))
    vi.stubGlobal('fetch', vi.fn().mockResolvedValue(response(
      trailer(9, 'generic%20failure', status, {
        'x-athena-authorization-trace': 'Bearer must-not-leak',
      }),
    )))

    const error = await grpcWebUnary(
      RunProfileService.method.listRunProfiles,
      { labId: 'lab-1' },
    ).catch((caught: unknown) => caught)

    expect(error).toBeInstanceOf(GrpcWebError)
    expect(error).toEqual(expect.objectContaining<Partial<GrpcWebError>>({
      code: 9,
      message: 'Agent is closed',
      reason: 'AGENT_CLOSED',
      failure: {
        kind: 'failed_precondition',
        code: 'AGENT_CLOSED',
        message: 'Agent is closed',
        retryable: false,
        certainty: 'known',
      },
      cursorFailure: CursorFailureReason.SCOPE_MISMATCH,
      fieldViolations: [
        { field: 'agent_id', description: 'must be active' },
        { field: 'text', description: 'must be non-empty' },
      ],
    }))
    expect([...(error as GrpcWebError).metadata.entries()]).toEqual([
      ['grpc-status', '9'],
      ['grpc-message', 'generic%20failure'],
    ])
    expect((error as GrpcWebError).metadata.has('grpc-status-details-bin')).toBe(false)
    expect((error as GrpcWebError).metadata.has('x-athena-authorization-trace')).toBe(false)
    const unknown = (error as GrpcWebError).details.find(
      (detail) => detail.kind === 'unknown',
    )
    expect(unknown).toEqual({
      kind: 'unknown',
      typeUrl: 'type.googleapis.com/internal.AuthorizationTrace',
    })
    expect(unknown).not.toHaveProperty('value')
  })

  it('keeps the primary trailer error when structured details are malformed or mismatched', async () => {
    const mismatched = toBinary(StatusSchema, create(StatusSchema, {
      code: 3,
      message: 'must not replace the trailer',
      details: [{
        typeUrl: 'type.googleapis.com/athena.common.v1.Failure',
        value: toBinary(FailureSchema, create(FailureSchema, {
          kind: FailureKind.INVALID_ARGUMENT,
          code: 'wrong_reason',
          message: 'different message',
          retryable: false,
          certainty: FailureCertainty.KNOWN,
        })),
      }],
    }))
    const fetchMock = vi.fn()
      .mockResolvedValueOnce(response(trailer(9, 'primary%20error', mismatched)))
      .mockResolvedValueOnce(response(frame(
        0x80,
        new TextEncoder().encode(
          'grpc-status: 9\r\ngrpc-message: primary%20error\r\ngrpc-status-details-bin: !!!\r\n',
        ),
      )))
    vi.stubGlobal('fetch', fetchMock)

    for (let attempt = 0; attempt < 2; attempt += 1) {
      const error = await grpcWebUnary(
        RunProfileService.method.listRunProfiles,
        { labId: 'lab-1' },
      ).catch((caught: unknown) => caught)
      expect(error).toEqual(expect.objectContaining<Partial<GrpcWebError>>({
        code: 13,
        message: 'gRPC error response omitted a valid canonical Failure',
        reason: 'grpc_protocol_failure',
        failureKind: 'protocol',
        fieldViolations: [],
      }))
      expect((error as GrpcWebError).details).toEqual([])
    }
  })

  it('classifies a clean stream EOF without grpc-status as a transport failure', async () => {
    const update = create(WatchRunsResponseSchema, {
      update: {
        case: 'snapshotComplete',
        value: {},
      },
    })
    vi.stubGlobal('fetch', vi.fn().mockResolvedValue(response(
      frame(0, toBinary(WatchRunsResponseSchema, update)),
    )))

    const updates: string[] = []
    const error = await (async () => {
      try {
        for await (const next of grpcWebServerStream(
          RunService.method.watchRuns,
          { runIds: ['run-1'] },
        )) {
          updates.push(next.update.case)
        }
        return null
      } catch (caught) {
        return caught
      }
    })()

    expect(updates).toEqual(['snapshotComplete'])
    expect(error).toEqual(expect.objectContaining<Partial<GrpcWebError>>({
      code: 14,
      failureKind: 'transport',
      message: 'gRPC-Web response omitted grpc-status',
    }))
  })

  it('classifies a raw HTTP 500 response as a retryable transport failure', async () => {
    vi.stubGlobal('fetch', vi.fn().mockResolvedValue(new Response(
      'temporary proxy failure',
      { status: 500, statusText: 'Internal Server Error' },
    )))

    const error = await grpcWebUnary(
      RunProfileService.method.listRunProfiles,
      { labId: 'lab-1' },
    ).catch((caught: unknown) => caught)

    expect(error).toEqual(expect.objectContaining<Partial<GrpcWebError>>({
      code: 14,
      failureKind: 'transport',
      message: 'temporary proxy failure',
    }))
  })

  it('refreshes a raw HTTP 401 and retries a unary call with the replacement token', async () => {
    useAuthStore.getState().setToken(accessToken('stale'))
    const output = create(ListRunProfilesResponseSchema, {
      profiles: [{ profileId: 'profile-1', name: 'Fast' }],
    })
    const fetchMock = vi.fn()
      .mockResolvedValueOnce(new Response('expired access token', {
        status: 401,
        statusText: 'Unauthorized',
      }))
      .mockResolvedValueOnce(new Response(JSON.stringify({ access_token: accessToken('fresh') }), {
        headers: { 'content-type': 'application/json' },
      }))
      .mockResolvedValueOnce(response(
        frame(0, toBinary(ListRunProfilesResponseSchema, output)),
        trailer(),
      ))
    vi.stubGlobal('fetch', fetchMock)

    await expect(grpcWebUnary(
      RunProfileService.method.listRunProfiles,
      { labId: 'lab-1' },
    )).resolves.toEqual(output)

    expect(fetchMock).toHaveBeenCalledTimes(3)
    const [firstPath, firstInit] = fetchMock.mock.calls[0] as [string, RequestInit]
    expect(firstPath).toBe('/athena.run.v1.RunProfileService/ListRunProfiles')
    expect(new Headers(firstInit.headers).get('authorization')).toBe(`Bearer ${accessToken('stale')}`)
    expect(fetchMock).toHaveBeenNthCalledWith(2, '/api/auth/refresh', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: '{}',
      credentials: 'include',
    })
    const [retryPath, retryInit] = fetchMock.mock.calls[2] as [string, RequestInit]
    expect(retryPath).toBe(firstPath)
    expect(new Headers(retryInit.headers).get('authorization')).toBe(`Bearer ${accessToken('fresh')}`)
  })

  it('refreshes a raw HTTP 401 before retrying a stream that has not yielded', async () => {
    useAuthStore.getState().setToken(accessToken('stale'))
    const update = create(WatchRunsResponseSchema, {
      update: {
        case: 'snapshotComplete',
        value: {},
      },
    })
    const fetchMock = vi.fn()
      .mockResolvedValueOnce(new Response('expired access token', {
        status: 401,
        statusText: 'Unauthorized',
      }))
      .mockResolvedValueOnce(new Response(JSON.stringify({ access_token: accessToken('fresh') }), {
        headers: { 'content-type': 'application/json' },
      }))
      .mockResolvedValueOnce(response(
        frame(0, toBinary(WatchRunsResponseSchema, update)),
        trailer(),
      ))
    vi.stubGlobal('fetch', fetchMock)

    const updates = []
    for await (const next of grpcWebServerStream(
      RunService.method.watchRuns,
      { runIds: ['run-1'] },
    )) {
      updates.push(next.update.case)
    }

    expect(updates).toEqual(['snapshotComplete'])
    expect(fetchMock).toHaveBeenCalledTimes(3)
    const [, retryInit] = fetchMock.mock.calls[2] as [string, RequestInit]
    expect(new Headers(retryInit.headers).get('authorization')).toBe(`Bearer ${accessToken('fresh')}`)
  })

  it('does not refresh or restart a stream after it has yielded data', async () => {
    useAuthStore.getState().setToken('stale-token')
    const update = create(WatchRunsResponseSchema, {
      update: {
        case: 'snapshotComplete',
        value: {},
      },
    })
    const message = 'access token expired'
    const failure = create(FailureSchema, {
      kind: FailureKind.UNAUTHENTICATED,
      code: 'unauthenticated',
      message,
      retryable: false,
      certainty: FailureCertainty.KNOWN,
    })
    const details = toBinary(StatusSchema, create(StatusSchema, {
      code: 16,
      message,
      details: [{
        typeUrl: 'type.googleapis.com/athena.common.v1.Failure',
        value: toBinary(FailureSchema, failure),
      }],
    }))
    const fetchMock = vi.fn().mockResolvedValue(response(
      frame(0, toBinary(WatchRunsResponseSchema, update)),
      trailer(16, message, details),
    ))
    vi.stubGlobal('fetch', fetchMock)

    const updates: string[] = []
    const error = await (async () => {
      try {
        for await (const next of grpcWebServerStream(
          RunService.method.watchRuns,
          { runIds: ['run-1'] },
        )) {
          updates.push(next.update.case)
        }
        return null
      } catch (caught) {
        return caught
      }
    })()

    expect(updates).toEqual(['snapshotComplete'])
    expect(error).toEqual(expect.objectContaining<Partial<GrpcWebError>>({
      code: 16,
      failure: expect.objectContaining({ kind: 'unauthenticated' }),
    }))
    expect(fetchMock).toHaveBeenCalledTimes(1)
    expect(useAuthStore.getState().token).toBe('stale-token')
  })

  it('preserves a typed unauthenticated failure when a raw HTTP 401 cannot refresh', async () => {
    useAuthStore.getState().setToken('expired-token')
    const fetchMock = vi.fn()
      .mockResolvedValueOnce(new Response('expired access token', {
        status: 401,
        statusText: 'Unauthorized',
      }))
      .mockResolvedValueOnce(new Response(null, { status: 401 }))
      .mockResolvedValueOnce(new Response(null, { status: 204 }))
    vi.stubGlobal('fetch', fetchMock)

    await expect(grpcWebUnary(
      RunProfileService.method.listRunProfiles,
      { labId: 'lab-1' },
    )).rejects.toEqual(expect.objectContaining<Partial<GrpcWebError>>({
      code: 16,
      failureKind: 'protocol',
      failure: {
        kind: 'unauthenticated',
        code: 'unauthenticated',
        message: 'expired access token',
        retryable: false,
        certainty: 'known',
      },
    }))

    expect(useAuthStore.getState().token).toBeNull()
    expect(fetchMock).toHaveBeenCalledTimes(2)
  })

  it.each([
    {
      name: 'invalid frame flags',
      body: response(frame(0x40, new Uint8Array())),
      message: 'Invalid gRPC-Web frame flags: 64',
    },
    {
      name: 'invalid protobuf message',
      body: response(frame(0, new Uint8Array([0xff])), trailer()),
      message: 'Unary gRPC-Web response contained an invalid message',
    },
  ])('classifies $name as a terminal protocol failure', async ({ body, message }) => {
    const fetchMock = vi.fn().mockResolvedValue(body)
    vi.stubGlobal('fetch', fetchMock)

    const error = await grpcWebUnary(
      RunProfileService.method.listRunProfiles,
      { labId: 'lab-1' },
    ).catch((caught: unknown) => caught)

    expect(error).toEqual(expect.objectContaining<Partial<GrpcWebError>>({
      code: 13,
      failureKind: 'protocol',
      message,
      failure: {
        kind: 'internal', code: 'grpc_protocol_failure', message,
        certainty: 'unknown', retryable: false,
      },
    }))
    expect(fetchMock).toHaveBeenCalledTimes(1)
    expect(retryRead(0, error)).toBe(false)
  })

  it('keeps refresh outages retryable without logging out', async () => {
    useAuthStore.getState().setToken('expired-token')
    const fetchMock = vi.fn()
      .mockResolvedValueOnce(new Response('', { status: 401 }))
      .mockResolvedValueOnce(new Response('', { status: 503 }))
    vi.stubGlobal('fetch', fetchMock)
    await expect(grpcWebUnary(RunProfileService.method.listRunProfiles, { labId: 'lab-1' }))
      .rejects.toBeInstanceOf(AuthRecoveryUnavailable)
    expect(retryRead(0, new AuthRecoveryUnavailable())).toBe(true)
    expect(useAuthStore.getState().token).toBe('expired-token')
    expect(fetchMock).toHaveBeenCalledTimes(2)
  })

})

function accessToken(rotation: string) {
  return `header.${btoa(JSON.stringify({ sub: '10000000-0000-4000-8000-000000000001', rotation }))}.signature`
}
