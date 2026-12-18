import {
  infiniteQueryOptions,
  type QueryClient,
} from '@tanstack/react-query'

import { RunEventOrder } from '@/api/generated/proto/athena/run/v1/event_pb'
import { RunEventService } from '@/api/generated/proto/athena/run/v1/run_service_pb'
import { GrpcWebError, grpcWebUnary } from '@/api/grpcWeb'
import { runKeys, type RunEventsKeyOptions } from '@/api/queryKeys'
import { eventTypeFilter, runEvent } from '@/api/runEventAdapter'
import type { Event } from '@/types'

export const DEFAULT_RUN_EVENT_HISTORY_PAGE_SIZE = 100

export interface RunEventHistoryPage {
  events: Event[]
  has_more: boolean
  next_cursor: string | null
  total: number | null
  run_ids: string[]
}

/**
 * A governed page token failed. Keeping this distinct from a first-page
 * failure lets the hook discard the stale snapshot exactly once without
 * treating unrelated gRPC failures as recoverable cursors.
 */
export class RunEventHistoryCursorError extends Error {
  constructor(
    public readonly grpcError: GrpcWebError,
    public readonly pageToken: string,
  ) {
    super(grpcError.message)
    this.name = 'RunEventHistoryCursorError'
  }
}

export function runEventHistoryQueryOptions(
  runId: string,
  options: RunEventsKeyOptions = {},
) {
  const pageSize = options.pageSize ?? DEFAULT_RUN_EVENT_HISTORY_PAGE_SIZE
  return infiniteQueryOptions({
    queryKey: runKeys.events(runId, {
      eventType: options.eventType,
      nodeId: options.nodeId,
      pageSize,
    }),
    queryFn: async ({ pageParam }): Promise<RunEventHistoryPage> => {
      try {
        const response = await grpcWebUnary(
          RunEventService.method.queryRunEvents,
          {
            runIds: [runId],
            eventTypes: options.eventType
              ? [eventTypeFilter(options.eventType)]
              : [],
            nodeId: options.nodeId,
            order: RunEventOrder.DESCENDING,
            page: {
              pageSize,
              pageToken: pageParam ?? undefined,
            },
          },
        )
        const nextCursor = response.page?.nextPageToken || null
        return {
          events: response.events.map(runEvent),
          has_more: nextCursor !== null,
          next_cursor: nextCursor,
          total: null,
          run_ids: [runId],
        }
      } catch (error) {
        if (
          pageParam
          && error instanceof GrpcWebError
          && error.cursorFailure !== undefined
        ) {
          throw new RunEventHistoryCursorError(error, pageParam)
        }
        throw error
      }
    },
    initialPageParam: null as string | null,
    getNextPageParam: (lastPage) =>
      lastPage.has_more && lastPage.next_cursor
        ? lastPage.next_cursor
        : undefined,
    staleTime: 60_000,
  })
}

/**
 * Replace one stale signed snapshot after a continuation-token failure.
 * The replacement always starts without a page token.
 */
export function recoverRunEventHistoryQuery(
  queryClient: QueryClient,
  runId: string,
  options: RunEventsKeyOptions,
) {
  const queryKey = runEventHistoryQueryOptions(runId, options).queryKey
  return queryClient.resetQueries({ queryKey, exact: true })
}

/**
 * Establish the unfiltered durable history side of the history/live bridge.
 * All older snapshot variants are removed so no continuation token can be
 * combined with this new first-page snapshot.
 */
export async function establishRunEventHistory(
  queryClient: QueryClient,
  runId: string,
): Promise<string | null> {
  const root = runKeys.eventHistoryRoot(runId)
  await queryClient.cancelQueries({ queryKey: root, exact: false })
  queryClient.removeQueries({ queryKey: root, exact: false })
  const history = await queryClient.fetchInfiniteQuery(
    runEventHistoryQueryOptions(runId),
  )
  return history.pages[0]?.events[0]?.id ?? null
}
