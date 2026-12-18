import { InfiniteQueryObserver, QueryClient } from '@tanstack/react-query'
import { waitFor } from '@testing-library/react'
import { describe, expect, it } from 'vitest'

import {
  appendLiveSessionEntry,
  refreshSessionEntrySnapshot,
} from '../sessionEntryCache'
import { sessionKeys } from '../sessionKeys'
import type { SessionEntry } from '@/types'

interface EntryPage {
  entries: SessionEntry[]
  nextPageToken: string | null
}

function entry(id: string, seq: number): SessionEntry {
  return {
    id,
    transcript_id: 'transcript-1',
    seq,
    kind: 'assistant_text',
    display_text: id,
    output: {
      type: 'text',
      content: id,
      metadata: { entry_id: id, seq, role: 'assistant' },
    },
    signals: [],
    created_at: `2026-03-11T00:00:0${seq}Z`,
  }
}

function deferred<T>() {
  let resolve!: (value: T) => void
  let reject!: (reason: Error) => void
  const promise = new Promise<T>((resolvePromise, rejectPromise) => {
    resolve = resolvePromise
    reject = rejectPromise
  })
  return { promise, reject, resolve }
}

function activeHistoryObserver(
  queryClient: QueryClient,
  queryFn: () => Promise<EntryPage>,
) {
  return new InfiniteQueryObserver(queryClient, {
    queryKey: sessionKeys.entriesInfinite('lab-1', 'session-1', 'transcript-1'),
    queryFn,
    initialPageParam: undefined as string | undefined,
    getNextPageParam: (lastPage) => lastPage.nextPageToken ?? undefined,
  })
}

describe('session entry snapshot reconciliation', () => {
  it('keeps stale history visible and prunes only the captured live overlay after success', async () => {
    const queryClient = new QueryClient({
      defaultOptions: { queries: { retry: false } },
    })
    const captured = entry('captured', 1)
    const arrivedDuringRefresh = entry('arrived-during-refresh', 2)
    const refreshResult = deferred<EntryPage>()
    let reads = 0
    const observer = activeHistoryObserver(queryClient, async () => {
      reads += 1
      if (reads === 1) return { entries: [captured], nextPageToken: null }
      return refreshResult.promise
    })
    const unsubscribe = observer.subscribe(() => undefined)
    await waitFor(() => expect(reads).toBe(1))

    appendLiveSessionEntry(queryClient, 'lab-1', 'session-1', 'transcript-1', captured)
    const refreshing = refreshSessionEntrySnapshot(
      queryClient,
      'lab-1',
      'session-1',
      'transcript-1',
    )
    await waitFor(() => expect(reads).toBe(2))

    expect(observer.getCurrentResult().data?.pages[0].entries).toEqual([captured])
    appendLiveSessionEntry(
      queryClient,
      'lab-1',
      'session-1',
      'transcript-1',
      arrivedDuringRefresh,
    )
    refreshResult.resolve({ entries: [captured], nextPageToken: null })
    await refreshing

    expect(queryClient.getQueryData<SessionEntry[]>(
      sessionKeys.liveEntries('lab-1', 'session-1', 'transcript-1'),
    )).toEqual([arrivedDuringRefresh])
    unsubscribe()
  })

  it('preserves the stale snapshot and live overlay when refresh fails', async () => {
    const queryClient = new QueryClient({
      defaultOptions: { queries: { retry: false } },
    })
    const captured = entry('captured', 1)
    let reads = 0
    const observer = activeHistoryObserver(queryClient, async () => {
      reads += 1
      if (reads === 1) return { entries: [captured], nextPageToken: null }
      throw new Error('offline')
    })
    const unsubscribe = observer.subscribe(() => undefined)
    await waitFor(() => expect(reads).toBe(1))
    appendLiveSessionEntry(queryClient, 'lab-1', 'session-1', 'transcript-1', captured)

    await expect(refreshSessionEntrySnapshot(
      queryClient,
      'lab-1',
      'session-1',
      'transcript-1',
    )).rejects.toThrow('offline')

    expect(observer.getCurrentResult().data?.pages[0].entries).toEqual([captured])
    expect(queryClient.getQueryData<SessionEntry[]>(
      sessionKeys.liveEntries('lab-1', 'session-1', 'transcript-1'),
    )).toEqual([captured])
    unsubscribe()
  })
})
