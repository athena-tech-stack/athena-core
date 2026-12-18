import {
  create,
  fromBinary,
  toBinary,
  type DescMethodServerStreaming,
  type DescMethodUnary,
  type MessageInitShape,
  type MessageShape,
} from '@bufbuild/protobuf'

import { captureAuth, recoverAuth, type AuthSnapshot } from '@/stores/authSession'
import { protoFailure } from './failure'
import {
  CursorFailureReason,
  CursorFailureSchema,
  FailureSchema,
} from '@/api/generated/proto/athena/common/v1/errors_pb'
import { BadRequestSchema } from '@/api/generated/proto/google/rpc/error_details_pb'
import { StatusSchema } from '@/api/generated/proto/google/rpc/status_pb'
import type { Failure } from '@/types'

const GRPC_WEB_CONTENT_TYPE = 'application/grpc-web+proto'
const DATA_FRAME = 0x00
const TRAILER_FRAME = 0x80
const COMPRESSED_FRAME = 0x01

export interface GrpcWebCallOptions {
  signal?: AbortSignal
}

export interface GrpcWebFieldViolation {
  field: string
  description: string
}

export type GrpcWebStatusDetail =
  | { kind: 'failure'; failure: Failure }
  | { kind: 'bad_request'; fieldViolations: readonly GrpcWebFieldViolation[] }
  | { kind: 'cursor_failure'; reason: CursorFailureReason }
  | { kind: 'unknown'; typeUrl: string }

export type GrpcWebFailureKind = 'status' | 'transport' | 'protocol'

function publicGrpcMetadata(
  metadata: ReadonlyMap<string, string>,
): ReadonlyMap<string, string> {
  const publicMetadata = new Map<string, string>()
  for (const key of ['grpc-status', 'grpc-message']) {
    const value = metadata.get(key)
    if (value !== undefined) publicMetadata.set(key, value)
  }
  return publicMetadata
}

export class GrpcWebError extends Error {
  public readonly metadata: ReadonlyMap<string, string>
  public readonly details: readonly GrpcWebStatusDetail[]
  public readonly failure: Failure
  public readonly reason: string
  public readonly fieldViolations: readonly GrpcWebFieldViolation[]
  public readonly cursorFailure: CursorFailureReason | undefined

  constructor(
    public readonly code: number,
    message: string,
    metadata: ReadonlyMap<string, string> = new Map(),
    details: readonly GrpcWebStatusDetail[] = [],
    public readonly failureKind: GrpcWebFailureKind = 'status',
  ) {
    super(message || `gRPC request failed with code ${code}`)
    this.name = 'GrpcWebError'
    this.metadata = publicGrpcMetadata(metadata)
    this.details = details
    this.failure = details.find(
      (detail): detail is Extract<GrpcWebStatusDetail, { kind: 'failure' }> =>
        detail.kind === 'failure',
    )?.failure ?? {
      kind: failureKind === 'transport' ? 'unavailable' : 'internal',
      code: failureKind === 'transport' ? 'grpc_transport_failure' : 'grpc_protocol_failure',
      message: this.message,
      retryable: failureKind === 'transport',
      // Without a canonical Failure, a response cannot prove the request's outcome.
      certainty: 'unknown',
    }
    this.reason = this.failure.code
    this.fieldViolations = details.flatMap((detail) =>
      detail.kind === 'bad_request' ? [...detail.fieldViolations] : [])
    this.cursorFailure = details.find(
      (detail): detail is Extract<GrpcWebStatusDetail, { kind: 'cursor_failure' }> =>
        detail.kind === 'cursor_failure',
    )?.reason
  }
}

function transportError(
  message: string,
  code = 14,
  metadata: ReadonlyMap<string, string> = new Map(),
): GrpcWebError {
  return new GrpcWebError(code, message, metadata, [], 'transport')
}

function protocolError(message: string, code = 13): GrpcWebError {
  return new GrpcWebError(code, message, new Map(), [], 'protocol')
}

interface GrpcWebFrame {
  trailer: boolean
  payload: Uint8Array
}

function methodPath(method: DescMethodUnary | DescMethodServerStreaming): string {
  return `/${method.parent.typeName}/${method.name}`
}

function frame(payload: Uint8Array): Uint8Array<ArrayBuffer> {
  const framed = new Uint8Array(payload.length + 5)
  const view = new DataView(framed.buffer)
  framed[0] = DATA_FRAME
  view.setUint32(1, payload.length, false)
  framed.set(payload, 5)
  return framed
}

function concat(
  left: Uint8Array<ArrayBufferLike>,
  right: Uint8Array<ArrayBufferLike>,
): Uint8Array<ArrayBuffer> {
  const combined = new Uint8Array(left.length + right.length)
  combined.set(left)
  combined.set(right, left.length)
  return combined
}

async function* responseFrames(response: Response): AsyncGenerator<GrpcWebFrame> {
  if (!response.body) {
    throw transportError('gRPC-Web response did not contain a body')
  }

  const reader = response.body.getReader()
  let pending: Uint8Array<ArrayBufferLike> = new Uint8Array()
  try {
    while (true) {
      const { done, value } = await reader.read()
      if (done) break
      pending = concat(pending, value)

      while (pending.length >= 5) {
        const flags = pending[0]
        const length = new DataView(
          pending.buffer,
          pending.byteOffset + 1,
          4,
        ).getUint32(0, false)
        if (pending.length < length + 5) break

        if ((flags & COMPRESSED_FRAME) !== 0) {
          throw protocolError('Compressed gRPC-Web frames are not supported', 12)
        }
        if ((flags & ~(TRAILER_FRAME | COMPRESSED_FRAME)) !== 0) {
          throw protocolError(`Invalid gRPC-Web frame flags: ${flags}`)
        }

        const payload = pending.slice(5, length + 5)
        pending = pending.slice(length + 5)
        yield { trailer: (flags & TRAILER_FRAME) !== 0, payload }
      }
    }
  } finally {
    // Returning early or rejecting a frame must also close the HTTP body, so
    // the server can release its subscription and admission lease.
    await reader.cancel().catch(() => undefined)
    reader.releaseLock()
  }

  if (pending.length !== 0) {
    throw transportError('gRPC-Web response ended with a truncated frame')
  }
}

function parseTrailers(payload: Uint8Array): ReadonlyMap<string, string> {
  const metadata = new Map<string, string>()
  const text = new TextDecoder().decode(payload)
  for (const line of text.split(/\r?\n/)) {
    if (!line) continue
    const separator = line.indexOf(':')
    if (separator <= 0) continue
    metadata.set(
      line.slice(0, separator).trim().toLowerCase(),
      line.slice(separator + 1).trim(),
    )
  }
  return metadata
}

function decodeStandardBase64(value: string): Uint8Array {
  if (
    value.length % 4 === 1
    || !/^(?:[A-Za-z0-9+/]{4})*(?:[A-Za-z0-9+/]{2}(?:==)?|[A-Za-z0-9+/]{3}=?|)?$/.test(value)
  ) {
    throw new Error('invalid base64')
  }
  const padded = value.padEnd(value.length + ((4 - value.length % 4) % 4), '=')
  const decoded = atob(padded)
  return Uint8Array.from(decoded, (character) => character.charCodeAt(0))
}

function governedCursorFailureReason(value: number): CursorFailureReason | null {
  switch (value) {
    case CursorFailureReason.UNSPECIFIED:
    case CursorFailureReason.INVALID:
    case CursorFailureReason.SCOPE_MISMATCH:
    case CursorFailureReason.STATE_MISMATCH:
    case CursorFailureReason.OUTSIDE_RETENTION:
      return value
    default:
      return null
  }
}

interface DecodedGrpcStatus {
  message: string
  details: GrpcWebStatusDetail[]
}

function decodeGrpcStatusDetails(
  metadata: ReadonlyMap<string, string>,
  trailerCode: number,
): DecodedGrpcStatus | null {
  const encoded = metadata.get('grpc-status-details-bin')
  if (!encoded) return null
  try {
    const status = fromBinary(StatusSchema, decodeStandardBase64(encoded))
    if (status.code !== trailerCode) return null

    const details: GrpcWebStatusDetail[] = []
    let hasFailure = false
    for (const detail of status.details) {
      switch (detail.typeUrl) {
        case 'type.googleapis.com/athena.common.v1.Failure': {
          if (hasFailure) return null
          const decoded = fromBinary(FailureSchema, detail.value)
          const failure = protoFailure(decoded)
          if (!failure || failure.message !== status.message) return null
          details.push({ kind: 'failure', failure })
          hasFailure = true
          break
        }
        case 'type.googleapis.com/google.rpc.BadRequest': {
          const badRequest = fromBinary(BadRequestSchema, detail.value)
          details.push({
            kind: 'bad_request',
            fieldViolations: badRequest.fieldViolations.map((violation) => ({
              field: violation.field,
              description: violation.description,
            })),
          })
          break
        }
        case 'type.googleapis.com/athena.common.v1.CursorFailure': {
          const cursorFailure = fromBinary(CursorFailureSchema, detail.value)
          const reason = governedCursorFailureReason(cursorFailure.reason)
          details.push(reason === null
            ? { kind: 'unknown', typeUrl: detail.typeUrl }
            : { kind: 'cursor_failure', reason })
          break
        }
        default:
          details.push({ kind: 'unknown', typeUrl: detail.typeUrl })
      }
    }
    return hasFailure ? { message: status.message, details } : null
  } catch {
    return null
  }
}

function statusFromTrailers(metadata: ReadonlyMap<string, string>): GrpcWebError | null {
  const rawCode = metadata.get('grpc-status')
  if (rawCode === undefined) {
    return transportError('gRPC-Web response omitted grpc-status', 14, metadata)
  }
  const code = Number.parseInt(rawCode, 10)
  if (!Number.isInteger(code)) {
    return new GrpcWebError(
      13,
      `Invalid grpc-status trailer: ${rawCode}`,
      metadata,
      [],
      'protocol',
    )
  }
  if (code === 0) return null
  const status = decodeGrpcStatusDetails(metadata, code)
  if (status === null) {
    return protocolError('gRPC error response omitted a valid canonical Failure')
  }
  return new GrpcWebError(
    code,
    status.message,
    metadata,
    status.details,
  )
}

function httpStatusCode(status: number): number {
  switch (status) {
    case 408:
      return 4
    case 400:
      return 3
    case 401:
      return 16
    case 403:
      return 7
    case 404:
      return 5
    case 409:
      return 10
    case 425:
    case 429:
      return 8
    case 501:
      return 12
    case 502:
    case 503:
    case 504:
      return 14
    case 500:
      return 14
    default:
      return 2
  }
}

async function fetchGrpcWeb(
  method: DescMethodUnary | DescMethodServerStreaming,
  requestBytes: Uint8Array,
  options: GrpcWebCallOptions,
  auth: AuthSnapshot,
): Promise<Response> {
  const headers = new Headers({
    accept: GRPC_WEB_CONTENT_TYPE,
    'content-type': GRPC_WEB_CONTENT_TYPE,
    'x-grpc-web': '1',
    'x-user-agent': 'athena-web',
  })
  const token = auth.token
  if (token) headers.set('authorization', `Bearer ${token}`)

  return fetch(methodPath(method), {
    method: 'POST',
    headers,
    body: frame(requestBytes),
    credentials: 'same-origin',
    signal: options.signal,
  })
}

async function requireHttpSuccess(response: Response): Promise<void> {
  if (response.ok) return
  const message = (await response.text().catch(() => '')).trim()
    || response.statusText
    || `HTTP ${response.status}`
  const details: readonly GrpcWebStatusDetail[] = response.status === 401
    ? [{
        kind: 'failure',
        failure: {
          kind: 'unauthenticated',
          code: 'unauthenticated',
          message,
          retryable: false,
          certainty: 'known',
        },
      }]
    : []
  const retryable = response.status === 408
    || response.status === 425
    || response.status === 429
    || (response.status >= 500 && response.status !== 501)
  throw new GrpcWebError(
    httpStatusCode(response.status),
    message,
    new Map(),
    details,
    retryable ? 'transport' : 'protocol',
  )
}

async function unaryAttempt<Method extends DescMethodUnary>(
  method: Method,
  requestBytes: Uint8Array,
  options: GrpcWebCallOptions,
  auth: AuthSnapshot,
): Promise<MessageShape<Method['output']>> {
  const response = await fetchGrpcWeb(method, requestBytes, options, auth)
  await requireHttpSuccess(response)

  let output: MessageShape<Method['output']> | undefined
  let trailers: ReadonlyMap<string, string> | undefined
  for await (const next of responseFrames(response)) {
    if (next.trailer) {
      trailers = parseTrailers(next.payload)
      continue
    }
    if (output !== undefined) {
      throw protocolError('Unary gRPC-Web response contained multiple messages')
    }
    try {
      output = fromBinary(
        method.output,
        next.payload,
      ) as MessageShape<Method['output']>
    } catch {
      throw protocolError('Unary gRPC-Web response contained an invalid message')
    }
  }

  const statusError = statusFromTrailers(trailers ?? new Map())
  if (statusError) throw statusError
  if (output === undefined) {
    throw protocolError('Unary gRPC-Web response omitted its message')
  }
  return output
}

export async function grpcWebUnary<Method extends DescMethodUnary>(
  method: Method,
  request: MessageInitShape<Method['input']>,
  options: GrpcWebCallOptions = {},
): Promise<MessageShape<Method['output']>> {
  const auth = captureAuth()
  const requestBytes = toBinary(method.input, create(method.input, request))
  try {
    return await unaryAttempt(method, requestBytes, options, auth)
  } catch (error) {
    if (error instanceof GrpcWebError && error.failure.kind === 'unauthenticated') {
      options.signal?.throwIfAborted()
      const recovery = await recoverAuth(auth)
      options.signal?.throwIfAborted()
      if (recovery.kind === 'ready') return unaryAttempt(method, requestBytes, options, recovery.auth)
    }
    throw error
  }
}

async function* streamingAttempt<Method extends DescMethodServerStreaming>(
  method: Method,
  requestBytes: Uint8Array,
  options: GrpcWebCallOptions,
  auth: AuthSnapshot,
): AsyncGenerator<MessageShape<Method['output']>> {
  const response = await fetchGrpcWeb(method, requestBytes, options, auth)
  await requireHttpSuccess(response)

  let trailers: ReadonlyMap<string, string> | undefined
  for await (const next of responseFrames(response)) {
    if (next.trailer) {
      trailers = parseTrailers(next.payload)
      continue
    }
    try {
      yield fromBinary(
        method.output,
        next.payload,
      ) as MessageShape<Method['output']>
    } catch {
      throw protocolError('Streaming gRPC-Web response contained an invalid message')
    }
  }

  const statusError = statusFromTrailers(trailers ?? new Map())
  if (statusError) throw statusError
}

export async function* grpcWebServerStream<Method extends DescMethodServerStreaming>(
  method: Method,
  request: MessageInitShape<Method['input']>,
  options: GrpcWebCallOptions = {},
): AsyncGenerator<MessageShape<Method['output']>> {
  const auth = captureAuth()
  const requestBytes = toBinary(method.input, create(method.input, request))
  let yielded = false
  try {
    for await (const message of streamingAttempt(method, requestBytes, options, auth)) {
      yielded = true
      yield message
    }
  } catch (error) {
    if (!yielded && error instanceof GrpcWebError && error.failure.kind === 'unauthenticated') {
      options.signal?.throwIfAborted()
      const recovery = await recoverAuth(auth)
      options.signal?.throwIfAborted()
      if (recovery.kind === 'ready') {
        yield* streamingAttempt(method, requestBytes, options, recovery.auth)
        return
      }
    }
    throw error
  }
}
