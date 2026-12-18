import {
  FailureKind,
  FailureCertainty,
} from '@/api/generated/proto/athena/common/v1/errors_pb'
import { create } from '@bufbuild/protobuf'
import { timestampFromDate } from '@bufbuild/protobuf/wkt'
import { QueryClient } from '@tanstack/react-query'
import { beforeEach, describe, expect, it, vi } from 'vitest'

import { CursorFailureReason } from '@/api/generated/proto/athena/common/v1/errors_pb'
import {
  RunEventDisplaySeverity,
  RunEventOrder,
  RunEventSchema,
  RunEventType,
} from '@/api/generated/proto/athena/run/v1/event_pb'
import { RunEventService } from '@/api/generated/proto/athena/run/v1/run_service_pb'
import { GrpcWebError, grpcWebUnary } from '@/api/grpcWeb'
import { runKeys } from '@/api/queryKeys'
import {
  establishRunEventHistory,
  recoverRunEventHistoryQuery,
  RunEventHistoryCursorError,
  runEventHistoryQueryOptions,
} from '@/api/runEventHistory'

vi.mock('@/api/grpcWeb', async (importOriginal) => {
  const actual = await importOriginal<typeof import('@/api/grpcWeb')>()
  return { ...actual, grpcWebUnary: vi.fn() }
})

const grpcWebUnaryMock = vi.mocked(grpcWebUnary)

function protoEvent(eventId = 9n) {
  return create(RunEventSchema, {
    eventId,
    runId: 'run-1',
    runSequence: eventId,
    createdAt: timestampFromDate(new Date('2026-08-25T12:00:00Z')),
    display: {
      category: 'gate',
      severity: RunEventDisplaySeverity.ERROR,
      summary: 'Gate failed',
    },
    payload: {
      case: 'gate',
      value: {
        change: {
          case: 'error',
          value: {
            triggerEventId: 4n,
            gateIds: [],
            failure: {
              kind: FailureKind.INTERNAL,
              code: 'gate_evaluation_failed',
              message: 'Invalid gate graph',
              retryable: false,
              certainty: FailureCertainty.KNOWN,
            },
          },
        },
      },
    },
  })
}

async function fetchPage(
  options: ReturnType<typeof runEventHistoryQueryOptions>,
  pageParam: string | null,
) {
  if (!options.queryFn) throw new Error('expected query function')
  return options.queryFn({ pageParam } as never)
}

describe('run event history query contract', () => {
  beforeEach(() => {
    grpcWebUnaryMock.mockReset()
  })

  it('queries a filtered durable page and maps its opaque continuation', async () => {
    grpcWebUnaryMock.mockResolvedValue({
      events: [protoEvent()],
      page: { nextPageToken: 'next-snapshot' },
    } as never)
    const options = runEventHistoryQueryOptions('run-1', {
      eventType: 'gate',
      nodeId: 'node-7',
      pageSize: 25,
    })

    await expect(fetchPage(options, 'current-snapshot')).resolves.toEqual({
      events: [
        expect.objectContaining({
          id: '9',
          run_id: 'run-1',
          event_type: 'gate',
          payload: {
            change: 'error',
            trigger_event_id: '4',
            gate_ids: [],
            failure: {
              kind: 'internal',
              code: 'gate_evaluation_failed',
              message: 'Invalid gate graph',
              retryable: false,
              certainty: 'known',
            },
          },
        }),
      ],
      has_more: true,
      next_cursor: 'next-snapshot',
      total: null,
      run_ids: ['run-1'],
    })
    expect(options.queryKey).toEqual([
      'runs',
      'run-1',
      'events',
      'history',
      'gate',
      'node-7',
      25,
    ])
    expect(grpcWebUnaryMock).toHaveBeenCalledWith(
      RunEventService.method.queryRunEvents,
      {
        runIds: ['run-1'],
        eventTypes: [RunEventType.GATE],
        nodeId: 'node-7',
        order: RunEventOrder.DESCENDING,
        page: { pageSize: 25, pageToken: 'current-snapshot' },
      },
    )
    expect(
      options.getNextPageParam?.(
        {
          events: [],
          has_more: true,
          next_cursor: 'next-snapshot',
          total: null,
          run_ids: ['run-1'],
        },
        [],
        null,
        [],
      ),
    ).toBe('next-snapshot')
  })

  it('uses canonical defaults and ends pagination when no cursor remains', async () => {
    grpcWebUnaryMock.mockResolvedValue({ events: [protoEvent()], page: {} } as never)
    const options = runEventHistoryQueryOptions('run-1')

    const page = await fetchPage(options, null)

    expect(page).toMatchObject({ has_more: false, next_cursor: null })
    expect(grpcWebUnaryMock).toHaveBeenCalledWith(
      RunEventService.method.queryRunEvents,
      expect.objectContaining({
        runIds: ['run-1'],
        eventTypes: [],
        nodeId: undefined,
        page: { pageSize: 100, pageToken: undefined },
      }),
    )
    expect(options.getNextPageParam?.(page, [page], null, [null])).toBeUndefined()
  })

  it('classifies only governed continuation failures as stale history cursors', async () => {
    const cursorError = new GrpcWebError(
      3,
      'snapshot changed',
      new Map(),
      [{ kind: 'cursor_failure', reason: CursorFailureReason.STATE_MISMATCH }],
    )
    grpcWebUnaryMock.mockRejectedValueOnce(cursorError)
    const options = runEventHistoryQueryOptions('run-1')

    const failure = await fetchPage(options, 'stale-token').catch((error: unknown) => error)

    expect(failure).toBeInstanceOf(RunEventHistoryCursorError)
    expect(failure).toMatchObject({ grpcError: cursorError, pageToken: 'stale-token' })

    grpcWebUnaryMock.mockRejectedValueOnce(cursorError)
    await expect(fetchPage(options, null)).rejects.toBe(cursorError)

    const transport = new GrpcWebError(14, 'unavailable')
    grpcWebUnaryMock.mockRejectedValueOnce(transport)
    await expect(fetchPage(options, 'token')).rejects.toBe(transport)
  })

  it('resets exactly one stale snapshot query', async () => {
    const queryClient = new QueryClient()
    const key = runEventHistoryQueryOptions('run-1', {
      eventType: 'metric',
      pageSize: 5,
    }).queryKey
    const siblingKey = runEventHistoryQueryOptions('run-1', {
      eventType: 'log',
      pageSize: 5,
    }).queryKey
    queryClient.setQueryData(key, { pages: ['stale'], pageParams: [null] })
    queryClient.setQueryData(siblingKey, { pages: ['keep'], pageParams: [null] })

    await recoverRunEventHistoryQuery(queryClient, 'run-1', {
      eventType: 'metric',
      pageSize: 5,
    })

    expect(queryClient.getQueryData(key)).toBeUndefined()
    expect(queryClient.getQueryData(siblingKey)).toEqual({
      pages: ['keep'],
      pageParams: [null],
    })
  })

  it('establishes a fresh unfiltered snapshot and returns its durable head', async () => {
    grpcWebUnaryMock.mockResolvedValue({ events: [protoEvent(14n)], page: {} } as never)
    const queryClient = new QueryClient({
      defaultOptions: { queries: { retry: false } },
    })
    const oldFilteredKey = runKeys.events('run-1', { eventType: 'log' })
    queryClient.setQueryData(oldFilteredKey, { pages: ['old'], pageParams: [null] })

    await expect(establishRunEventHistory(queryClient, 'run-1')).resolves.toBe('14')

    expect(queryClient.getQueryData(oldFilteredKey)).toBeUndefined()
    expect(queryClient.getQueryData(runKeys.events('run-1'))).toMatchObject({
      pages: [{ events: [expect.objectContaining({ id: '14' })] }],
    })
  })

  it('returns null when a fresh snapshot has no events', async () => {
    grpcWebUnaryMock.mockResolvedValue({ events: [], page: {} } as never)
    const queryClient = new QueryClient({
      defaultOptions: { queries: { retry: false } },
    })

    await expect(establishRunEventHistory(queryClient, 'run-empty')).resolves.toBeNull()
  })
})
