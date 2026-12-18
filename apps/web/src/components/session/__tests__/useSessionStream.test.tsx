import { SessionStreamPayloadSchema, type WatchAgentResponse } from '@/api/generated/proto/athena/session/v1/stream_pb'
import { sessionWire, agentWire, directiveWire } from '@/test/sessionContracts'
import { create, toJson, fromJson, type MessageInitShape } from '@bufbuild/protobuf'
import { timestampFromDate } from '@bufbuild/protobuf/wkt'
import { AgentItemSchema, AgentApprovalRequestKind, type AgentItem } from '@/api/generated/proto/athena/session/v1/agent_pb'
import { ValueSchema } from '@/api/generated/proto/athena/value/v1/value_pb'
import { agentItemEntry } from '@/api/agentItemAdapter'
import {
  InfiniteQueryObserver,
  QueryClient,
  QueryClientProvider,
  type InfiniteData,
} from '@tanstack/react-query'
import { act, renderHook, waitFor } from '@testing-library/react'
import type { ReactNode } from 'react'
import { beforeEach, describe, expect, it, vi } from 'vitest'

import { sessionKeys } from '@/api/sessionKeys'
import type {
  SessionEntry,
  SessionQueueSummary,
  SessionSummary,
  SessionTranscriptSummary,
} from '@/types'
import { useSessionStream } from '../useSessionStream'

type StreamOptions = {
  scopeKey: string | null
  enabled?: boolean
  onMessage?: (event: WatchAgentResponse) => void
  onOpen?: () => void
  request: (scope: string) => { agentId: string; resumeToken?: string }
}

let latestStreamOptions: StreamOptions | null = null
const reconnectStream = vi.fn()

vi.mock('@/hooks/useGrpcStream', () => ({
  useGrpcStream: vi.fn((options: StreamOptions) => {
    latestStreamOptions = options
    return {
      isConnected: true,
      isConnecting: false,
      error: null,
      retryCount: 0,
      reconnect: reconnectStream,
    }
  }),
}))

function committedItem(id: string, seq: number, content: MessageInitShape<AgentItem>['content'], agentId = 'transcript-1') {
  const item = create(AgentItemSchema, {
    id, agentId, sequence: BigInt(seq),
    createdAt: timestampFromDate(new Date(`2026-03-11T00:00:${String(seq).padStart(2, '0')}Z`)),
    content,
  })
  return {
    entry: agentItemEntry(item),
    encoded: toJson(AgentItemSchema, item),
  }
}

describe('useSessionStream', () => {
  beforeEach(() => {
    latestStreamOptions = null
    reconnectStream.mockReset()
  })

  it('starts from the snapshot cursor and advances through control checkpoints', () => {
    const queryClient = new QueryClient({
      defaultOptions: { queries: { retry: false } },
    })
    const onResyncRequired = vi.fn()
    const wrapper = ({ children }: { children: ReactNode }) => (
      <QueryClientProvider client={queryClient}>{children}</QueryClientProvider>
    )
    renderHook(
      () => useSessionStream('lab-1', 'session-1', 'transcript-1', 'snapshot-cursor', {
        onResyncRequired,
      }),
      { wrapper },
    )

    expect(latestStreamOptions?.request(latestStreamOptions.scopeKey ?? '').resumeToken).toBe('snapshot-cursor')

    latestStreamOptions?.onMessage?.({
      event: fromJson(SessionStreamPayloadSchema, { directive: directiveWire({
          directive_id: '00000000-0000-4000-8000-000000000001',
          kind: 'user_message',
          delivery_mode: 'auto',
          source_event_id: null,
          source_run_id: null,
          coalescing_key: null,
          created_at: '2026-03-11T00:00:00Z',
          preview_text: 'Hello',
          attachments: null,
        }) }),
      resumeToken: '7',
    } as WatchAgentResponse)
    expect(latestStreamOptions?.request(latestStreamOptions.scopeKey ?? '').resumeToken).toBe('7')

    latestStreamOptions?.onMessage?.({
      event: fromJson(SessionStreamPayloadSchema, { connected: { agentId: 'transcript-1' } }),
      resumeToken: '8',
    } as WatchAgentResponse)
    expect(latestStreamOptions?.request(latestStreamOptions.scopeKey ?? '').resumeToken).toBe('8')

    latestStreamOptions?.onMessage?.({
      event: fromJson(SessionStreamPayloadSchema, { resyncRequired: { agentId: 'transcript-1' } }),
      resumeToken: '9',
    } as WatchAgentResponse)

    expect(latestStreamOptions?.request(latestStreamOptions.scopeKey ?? '').resumeToken).toBe('9')
    expect(onResyncRequired).toHaveBeenCalledOnce()
  })

  it('does not open the live stream before the Agent snapshot supplies a cursor', () => {
    const queryClient = new QueryClient({
      defaultOptions: { queries: { retry: false } },
    })
    const wrapper = ({ children }: { children: ReactNode }) => (
      <QueryClientProvider client={queryClient}>{children}</QueryClientProvider>
    )
    const { rerender } = renderHook(
      ({ cursor }: { cursor: string | null }) =>
        useSessionStream('lab-1', 'session-1', 'transcript-1', cursor),
      { wrapper, initialProps: { cursor: null as string | null } },
    )

    expect(latestStreamOptions?.enabled).toBe(false)
    expect(latestStreamOptions?.request(latestStreamOptions.scopeKey ?? '').resumeToken).toBeUndefined()

    rerender({ cursor: 'snapshot-cursor' })

    expect(latestStreamOptions?.enabled).toBe(true)
    expect(latestStreamOptions?.request(latestStreamOptions.scopeKey ?? '').resumeToken).toBe('snapshot-cursor')
  })

  it('holds reconnect after resync until the canonical snapshot is refreshed', async () => {
    const queryClient = new QueryClient({
      defaultOptions: { queries: { retry: false } },
    })
    let finishRefresh: (() => void) | null = null
    const onResyncRequired = vi.fn(
      () =>
        new Promise<void>((resolve) => {
          finishRefresh = resolve
        }),
    )
    const wrapper = ({ children }: { children: ReactNode }) => (
      <QueryClientProvider client={queryClient}>{children}</QueryClientProvider>
    )
    renderHook(
      () =>
        useSessionStream('lab-1', 'session-1', 'transcript-1', 'snapshot-cursor', {
          onResyncRequired,
        }),
      { wrapper },
    )

    act(() => {
      latestStreamOptions?.onMessage?.({
        event: fromJson(SessionStreamPayloadSchema, { resyncRequired: { agentId: 'transcript-1' } }),
        resumeToken: 'resync-head',
      } as WatchAgentResponse)
    })

    expect(onResyncRequired).toHaveBeenCalledOnce()
    expect(latestStreamOptions?.enabled).toBe(false)

    await act(async () => {
      finishRefresh?.()
      await Promise.resolve()
    })

    expect(latestStreamOptions?.enabled).toBe(true)
    expect(latestStreamOptions?.request(latestStreamOptions.scopeKey ?? '').resumeToken).toBe('resync-head')
  })

  it('re-enables reconnect when resync reconciliation fails', async () => {
    const queryClient = new QueryClient({
      defaultOptions: { queries: { retry: false } },
    })
    let failRefresh: ((error: Error) => void) | null = null
    const onResyncRequired = vi.fn(
      () =>
        new Promise<void>((_resolve, reject) => {
          failRefresh = reject
        }),
    )
    const wrapper = ({ children }: { children: ReactNode }) => (
      <QueryClientProvider client={queryClient}>{children}</QueryClientProvider>
    )
    renderHook(
      () =>
        useSessionStream('lab-1', 'session-1', 'transcript-1', 'snapshot-cursor', {
          onResyncRequired,
        }),
      { wrapper },
    )

    act(() => {
      latestStreamOptions?.onMessage?.({
        event: fromJson(SessionStreamPayloadSchema, { resyncRequired: { agentId: 'transcript-1' } }),
        resumeToken: 'resync-head',
      } as WatchAgentResponse)
    })

    expect(latestStreamOptions?.enabled).toBe(false)

    await act(async () => {
      failRefresh?.(new Error('offline'))
      await Promise.resolve()
    })

    expect(latestStreamOptions?.enabled).toBe(true)
    expect(latestStreamOptions?.request(latestStreamOptions.scopeKey ?? '').resumeToken).toBe('resync-head')
  })

  it('accepts compaction notices only after the stream replay completes', () => {
    const queryClient = new QueryClient({
      defaultOptions: { queries: { retry: false } },
    })
    const onCompactionNotice = vi.fn()
    const wrapper = ({ children }: { children: ReactNode }) => (
      <QueryClientProvider client={queryClient}>{children}</QueryClientProvider>
    )
    renderHook(
      () => useSessionStream('lab-1', 'session-1', 'transcript-1', 'snapshot-cursor', {
        onCompactionNotice,
      }),
      { wrapper },
    )

    latestStreamOptions?.onOpen?.()
    latestStreamOptions?.onMessage?.({
      event: fromJson(SessionStreamPayloadSchema, { compactionNotice: {} }),
      resumeToken: '7',
    } as WatchAgentResponse)
    expect(onCompactionNotice).not.toHaveBeenCalled()

    latestStreamOptions?.onMessage?.({
      event: fromJson(SessionStreamPayloadSchema, { connected: { agentId: 'transcript-1' } }),
      resumeToken: '8',
    } as WatchAgentResponse)
    latestStreamOptions?.onMessage?.({
      event: fromJson(SessionStreamPayloadSchema, { compactionNotice: {} }),
      resumeToken: '9',
    } as WatchAgentResponse)

    expect(onCompactionNotice).toHaveBeenCalledOnce()
    expect(latestStreamOptions?.request(latestStreamOptions.scopeKey ?? '').resumeToken).toBe('9')
  })

  it('ignores replayed clear side effects while accepting a live clear', () => {
    const queryClient = new QueryClient({
      defaultOptions: { queries: { retry: false } },
    })
    const invalidateSpy = vi.spyOn(queryClient, 'invalidateQueries')
    const onCleared = vi.fn()
    const liveEntriesKey = sessionKeys.liveEntries(
      'lab-1',
      'session-1',
      'transcript-1',
    )
    const queueKey = sessionKeys.queue('lab-1', 'session-1', 'transcript-1')
    const existingEntry: SessionEntry = {
      id: 'entry-1',
      transcript_id: 'transcript-1',
      seq: 1,
      kind: 'assistant_text',
      display_text: 'Existing response',
      output: {
        type: 'text',
        content: 'Existing response',
        metadata: { entry_id: 'entry-1', seq: 1, role: 'assistant' },
      },
      signals: [],
      created_at: '2026-03-11T00:00:01Z',
    }
    const queue: SessionQueueSummary = {
      pending_count: 1,
      manual_pending_count: 1,
      auto_pending_count: 0,
      groups: [],
    }
    const cleared = {
      open_transcript_id: 'transcript-2',
      archived_entry_count: 1,
      cleared_pending_directive_count: 1,
    }
    queryClient.setQueryData(liveEntriesKey, [existingEntry])
    queryClient.setQueryData(queueKey, queue)

    const wrapper = ({ children }: { children: ReactNode }) => (
      <QueryClientProvider client={queryClient}>{children}</QueryClientProvider>
    )
    renderHook(
      () => useSessionStream('lab-1', 'session-1', 'transcript-1', 'snapshot-cursor', { onCleared }),
      { wrapper },
    )

    latestStreamOptions?.onOpen?.()
    latestStreamOptions?.onMessage?.({
      event: fromJson(SessionStreamPayloadSchema, { cleared: { openAgentId: cleared.open_transcript_id, archivedEntryCount: String(cleared.archived_entry_count), clearedPendingDirectiveCount: String(cleared.cleared_pending_directive_count) } }),
      resumeToken: '7',
    } as WatchAgentResponse)

    expect(latestStreamOptions?.request(latestStreamOptions.scopeKey ?? '').resumeToken).toBe('7')
    expect(onCleared).not.toHaveBeenCalled()
    expect(queryClient.getQueryData(liveEntriesKey)).toEqual([existingEntry])
    expect(queryClient.getQueryData(queueKey)).toEqual(queue)

    latestStreamOptions?.onMessage?.({
      event: fromJson(SessionStreamPayloadSchema, { connected: { agentId: 'transcript-1' } }),
      resumeToken: '8',
    } as WatchAgentResponse)

    for (const queryKey of [
      sessionKeys.sessions('lab-1'),
      sessionKeys.session('lab-1', 'session-1'),
      sessionKeys.transcripts('lab-1', 'session-1'),
      sessionKeys.transcript('lab-1', 'session-1', 'transcript-1'),
      queueKey,
    ]) {
      expect(invalidateSpy).toHaveBeenCalledWith({ queryKey, exact: true })
    }

    latestStreamOptions?.onMessage?.({
      event: fromJson(SessionStreamPayloadSchema, { cleared: { openAgentId: cleared.open_transcript_id, archivedEntryCount: String(cleared.archived_entry_count), clearedPendingDirectiveCount: String(cleared.cleared_pending_directive_count) } }),
      resumeToken: '9',
    } as WatchAgentResponse)

    expect(onCleared).toHaveBeenCalledOnce()
    expect(onCleared).toHaveBeenCalledWith(cleared)
    expect(queryClient.getQueryData(liveEntriesKey)).toEqual([])
    expect(queryClient.getQueryData<SessionQueueSummary>(queueKey)).toMatchObject({
      pending_count: 0,
      manual_pending_count: 0,
      auto_pending_count: 0,
      groups: [],
    })
  })

  it('advances replay cursors without presenting assistant deltas until connected', () => {
    const queryClient = new QueryClient({
      defaultOptions: { queries: { retry: false } },
    })
    const onAssistantTextDelta = vi.fn()
    const wrapper = ({ children }: { children: ReactNode }) => (
      <QueryClientProvider client={queryClient}>{children}</QueryClientProvider>
    )
    renderHook(
      () => useSessionStream('lab-1', 'session-1', 'transcript-1', 'snapshot-cursor', {
        onAssistantTextDelta,
      }),
      { wrapper },
    )

    latestStreamOptions?.onOpen?.()
    latestStreamOptions?.onMessage?.({
      event: fromJson(SessionStreamPayloadSchema, { assistantTextDelta: { directiveId: 'directive-1', streamId: 'stream-replayed', delta: 'old replayed text' } }),
      resumeToken: '7',
    } as WatchAgentResponse)

    expect(latestStreamOptions?.request(latestStreamOptions.scopeKey ?? '').resumeToken).toBe('7')
    expect(onAssistantTextDelta).not.toHaveBeenCalled()

    latestStreamOptions?.onMessage?.({
      event: fromJson(SessionStreamPayloadSchema, { connected: { agentId: 'transcript-1' } }),
      resumeToken: '8',
    } as WatchAgentResponse)
    latestStreamOptions?.onMessage?.({
      event: fromJson(SessionStreamPayloadSchema, { assistantTextDelta: { directiveId: 'directive-1', streamId: 'stream-replayed', delta: ' suffix that must remain hidden' } }),
      resumeToken: '9',
    } as WatchAgentResponse)
    latestStreamOptions?.onMessage?.({
      event: fromJson(SessionStreamPayloadSchema, { assistantTextDelta: { directiveId: 'directive-1', streamId: 'stream-live', delta: 'new live text' } }),
      resumeToken: '10',
    } as WatchAgentResponse)

    expect(onAssistantTextDelta).toHaveBeenCalledOnce()
    expect(onAssistantTextDelta).toHaveBeenCalledWith({
      directive_id: 'directive-1',
      stream_id: 'stream-live',
      delta: 'new live text',
    })
  })

  it('invalidates the transcript queue when directive state changes', () => {
    const queryClient = new QueryClient({
      defaultOptions: { queries: { retry: false } },
    })
    const invalidateSpy = vi.spyOn(queryClient, 'invalidateQueries')
    const queueKey = sessionKeys.queue('lab-1', 'session-1', 'transcript-1')
    queryClient.setQueryData<SessionQueueSummary>(queueKey, {
      pending_count: 1,
      manual_pending_count: 1,
      auto_pending_count: 0,
      groups: [],
    })

    const wrapper = ({ children }: { children: ReactNode }) => (
      <QueryClientProvider client={queryClient}>{children}</QueryClientProvider>
    )
    renderHook(
      () => useSessionStream('lab-1', 'session-1', 'transcript-1', 'snapshot-cursor'),
      { wrapper },
    )

    latestStreamOptions?.onMessage?.({
      event: fromJson(SessionStreamPayloadSchema, { directive: directiveWire({
          directive_id: '00000000-0000-4000-8000-000000000001',
          kind: 'user_message',
          delivery_mode: 'auto',
          source_event_id: null,
          source_run_id: null,
          coalescing_key: null,
          created_at: '2026-03-11T00:00:00Z',
          preview_text: 'Hello',
          attachments: null,
        }) }),
      resumeToken: '7',
    } as WatchAgentResponse)

    expect(invalidateSpy).toHaveBeenCalledWith({
      queryKey: queueKey,
      exact: true,
    })
    expect(invalidateSpy).not.toHaveBeenCalledWith({
      queryKey: sessionKeys.sessions('lab-1'),
      exact: true,
    })
  })

  it('applies pushed session snapshots without refetching over active runtime state', () => {
    const queryClient = new QueryClient({
      defaultOptions: { queries: { retry: false } },
    })
    const invalidateSpy = vi.spyOn(queryClient, 'invalidateQueries')
    const sessionsKey = sessionKeys.sessions('lab-1')
    const sessionKey = sessionKeys.session('lab-1', 'session-1')
    const transcriptsKey = sessionKeys.transcripts('lab-1', 'session-1')
    const transcriptKey = sessionKeys.transcript('lab-1', 'session-1', 'transcript-1')
    const sessionSummary: SessionSummary = {
      id: 'session-1',
      title: 'Session',
      created_by_user_id: 'user-1',
      status: 'idle',
      authoring_compute_pool_id: null,
      authoring_pool_version: 0,
      pending_directive_count: 0,
      open_transcript_id: 'transcript-1',
      active_runtime: null,
      created_at: '2026-03-11T00:00:00Z',
      last_activity: '2026-03-11T00:00:00Z',
    }
    const transcriptSummary: SessionTranscriptSummary = {
      id: 'transcript-1',
      session_id: 'session-1',
      ordinal: 1,
      display_name: 'Agent 1',
      starter_preview: '',
      is_open: true,
      status: 'idle',
      pending_directive_count: 0,
      model_route_id: 'route-claude-3.7',
      approval_mode: 'skip',
      active_runtime: null,
      created_at: '2026-03-11T00:00:00Z',
      ended_at: null,
    }
    queryClient.setQueryData<SessionSummary[]>(sessionsKey, [sessionSummary])
    queryClient.setQueryData<SessionSummary>(sessionKey, sessionSummary)
    queryClient.setQueryData<SessionTranscriptSummary[]>(transcriptsKey, [transcriptSummary])
    queryClient.setQueryData<SessionTranscriptSummary>(transcriptKey, transcriptSummary)

    const wrapper = ({ children }: { children: ReactNode }) => (
      <QueryClientProvider client={queryClient}>{children}</QueryClientProvider>
    )
    renderHook(
      () => useSessionStream('lab-1', 'session-1', 'transcript-1', 'snapshot-cursor'),
      { wrapper },
    )

    latestStreamOptions?.onMessage?.({
      event: fromJson(SessionStreamPayloadSchema, { session: { session: sessionWire({ ...sessionSummary, ...{
          id: 'session-1',
          title: 'Session',
          created_by_user_id: 'user-1',
          status: 'processing',
          authoring_compute_pool_id: 'pool-1',
          authoring_pool_version: 2,
          pending_directive_count: 0,
          open_transcript_id: 'transcript-1',
          active_runtime: {
            turn_id: 'turn-1',
            turn_index: 1,
            turn_phase: 'scheduling',
            active_pending_request: null,
            active_tool_calls: [
              {
                turn_call_id: 'turn-call-1',
                tool_index: 0,
                tool_use_id: 'call-1',
                tool_name: 'apply_patch',
                state: 'running',
              },
            ],
            active_tool_call_count: 1,
          },
        } }), agent: agentWire({
          ...transcriptSummary,
          status: 'processing',
          pending_directive_count: 1,
        }) } }),
      resumeToken: '8',
    } as WatchAgentResponse)

    const sessions = queryClient.getQueryData<SessionSummary[]>(sessionsKey)
    expect(sessions?.[0]?.status).toBe('processing')
    expect(sessions?.[0]?.active_runtime?.active_tool_calls).toHaveLength(1)
    const exactSession = queryClient.getQueryData<SessionSummary>(sessionKey)
    expect(exactSession?.status).toBe('processing')
    expect(exactSession?.active_runtime?.active_tool_calls).toHaveLength(1)
    const transcripts = queryClient.getQueryData<SessionTranscriptSummary[]>(transcriptsKey)
    expect(transcripts?.[0]?.status).toBe('processing')
    expect(transcripts?.[0]?.pending_directive_count).toBe(1)
    const exactTranscript = queryClient.getQueryData<SessionTranscriptSummary>(transcriptKey)
    expect(exactTranscript?.status).toBe('processing')
    expect(exactTranscript?.pending_directive_count).toBe(1)
    latestStreamOptions?.onMessage?.({
      event: fromJson(SessionStreamPayloadSchema, { connected: { agentId: 'transcript-1' } }),
      resumeToken: '9',
    } as WatchAgentResponse)
    invalidateSpy.mockClear()
    latestStreamOptions?.onMessage?.({
      event: fromJson(SessionStreamPayloadSchema, { session: {
        session: sessionWire(sessionSummary), agent: agentWire(transcriptSummary),
      } }),
      resumeToken: '10',
    } as WatchAgentResponse)
    expect(invalidateSpy).toHaveBeenCalledWith({
      queryKey: sessionKeys.entriesInfiniteRoot('lab-1', 'session-1', 'transcript-1'),
      exact: false,
      refetchType: 'active',
    }, { throwOnError: true })
    expect(invalidateSpy).not.toHaveBeenCalledWith({
      queryKey: sessionsKey,
      exact: true,
    })
    expect(invalidateSpy).toHaveBeenCalledWith({
      queryKey: sessionKeys.queue('lab-1', 'session-1', 'transcript-1'),
      exact: true,
    })
  })

  it('preserves list endpoint order when applying a session stream update', () => {
    const queryClient = new QueryClient({
      defaultOptions: { queries: { retry: false } },
    })
    const sessionsKey = sessionKeys.sessions('lab-1')
    const firstSession: SessionSummary = {
      id: 'session-1',
      title: 'First from API',
      created_by_user_id: 'user-1',
      status: 'idle',
      authoring_compute_pool_id: null,
      authoring_pool_version: 0,
      pending_directive_count: 0,
      open_transcript_id: 'transcript-1',
      active_runtime: null,
      created_at: '2026-03-12T00:00:00Z',
      last_activity: '2026-03-15T00:00:00Z',
    }
    const secondSession: SessionSummary = {
      ...firstSession,
      id: 'session-2',
      title: 'Second from API',
      open_transcript_id: null,
      created_at: '2026-03-10T00:00:00Z',
      last_activity: '2026-03-11T00:00:00Z',
    }
    const transcript: SessionTranscriptSummary = {
      id: 'transcript-1',
      session_id: 'session-1',
      ordinal: 1,
      display_name: 'Agent 1',
      starter_preview: '',
      is_open: true,
      status: 'idle',
      pending_directive_count: 0,
      model_route_id: 'route-1',
      approval_mode: 'skip',
      active_runtime: null,
      created_at: '2026-03-12T00:00:00Z',
      ended_at: null,
    }
    queryClient.setQueryData<SessionSummary[]>(sessionsKey, [firstSession, secondSession])

    const wrapper = ({ children }: { children: ReactNode }) => (
      <QueryClientProvider client={queryClient}>{children}</QueryClientProvider>
    )
    renderHook(
      () => useSessionStream('lab-1', 'session-1', 'transcript-1', 'snapshot-cursor'),
      { wrapper },
    )

    latestStreamOptions?.onMessage?.({
      event: fromJson(SessionStreamPayloadSchema, { session: { session: sessionWire({ ...firstSession, ...{
          last_activity: "2026-03-17T00:00:00Z",
          id: firstSession.id,
          title: firstSession.title,
          status: 'processing',
          authoring_compute_pool_id: firstSession.authoring_compute_pool_id,
          authoring_pool_version: firstSession.authoring_pool_version,
          pending_directive_count: 1,
          open_transcript_id: firstSession.open_transcript_id,
          active_runtime: null,
        } }), agent: agentWire({
          ...transcript,
          status: 'processing',
          pending_directive_count: 1,
        }) } }),
      resumeToken: '8',
    } as WatchAgentResponse)

    const sessions = queryClient.getQueryData<SessionSummary[]>(sessionsKey)
    expect(sessions?.map((session) => session.id)).toEqual(['session-1', 'session-2'])
    expect(sessions?.[0]?.status).toBe('processing')
    expect(sessions?.[0]?.last_activity).toBe('2026-03-17T00:00:00.000000Z')
    expect(queryClient.getQueryData(sessionKeys.session('lab-1', 'session-1'))).toEqual(sessions?.[0])
  })

  it.each([false, true])('updates linked resources without promoting collections or reviving a confirmed missing session (%s)', (missingSession) => {
    const queryClient = new QueryClient({
      defaultOptions: { queries: { retry: false } },
    })
    const sessionsKey = sessionKeys.sessions('lab-1')
    const sessionKey = sessionKeys.session('lab-1', 'session-1')
    const transcriptsKey = sessionKeys.transcripts('lab-1', 'session-1')
    const transcriptKey = sessionKeys.transcript('lab-1', 'session-1', 'transcript-1')
    const listedPeer: SessionSummary = {
      id: 'listed-peer',
      title: 'Listed peer',
      created_by_user_id: 'user-1',
      status: 'idle',
      authoring_compute_pool_id: null,
      authoring_pool_version: 0,
      pending_directive_count: 0,
      open_transcript_id: null,
      active_runtime: null,
      created_at: '2026-03-10T00:00:00Z',
      last_activity: '2026-03-10T00:00:00Z',
    }
    const linkedSession: SessionSummary = {
      ...listedPeer,
      id: 'session-1',
      title: 'Linked session',
      open_transcript_id: 'transcript-1',
      created_at: '2026-03-11T00:00:00Z',
      last_activity: '2026-03-11T00:00:00Z',
    }
    const listedAgent: SessionTranscriptSummary = {
      id: 'listed-agent',
      session_id: 'session-1',
      ordinal: 1,
      display_name: 'Listed agent',
      starter_preview: '',
      is_open: true,
      status: 'idle',
      pending_directive_count: 0,
      model_route_id: 'route-claude-3.7',
      approval_mode: 'skip',
      active_runtime: null,
      created_at: '2026-03-11T00:00:00Z',
      ended_at: null,
    }
    const linkedAgent: SessionTranscriptSummary = {
      ...listedAgent,
      id: 'transcript-1',
      ordinal: 2,
      display_name: 'Linked agent',
    }
    queryClient.setQueryData<SessionSummary[]>(sessionsKey, [listedPeer])
    queryClient.setQueryData<SessionSummary | null>(sessionKey, missingSession ? null : linkedSession)
    queryClient.setQueryData<SessionTranscriptSummary[]>(transcriptsKey, [listedAgent])
    queryClient.setQueryData<SessionTranscriptSummary>(transcriptKey, linkedAgent)

    const wrapper = ({ children }: { children: ReactNode }) => (
      <QueryClientProvider client={queryClient}>{children}</QueryClientProvider>
    )
    renderHook(
      () => useSessionStream('lab-1', 'session-1', 'transcript-1', 'snapshot-cursor'),
      { wrapper },
    )

    latestStreamOptions?.onMessage?.({
      event: fromJson(SessionStreamPayloadSchema, { session: { session: sessionWire({
          ...linkedSession,
          status: 'processing',
          pending_directive_count: 1,
        }), agent: agentWire({
          ...linkedAgent,
          status: 'processing',
          pending_directive_count: 1,
        }) } }),
      resumeToken: '8',
    } as WatchAgentResponse)

    expect(queryClient.getQueryData<SessionSummary[]>(sessionsKey)).toEqual([listedPeer])
    expect(queryClient.getQueryData<SessionTranscriptSummary[]>(transcriptsKey))
      .toEqual([listedAgent])
    const exactSession = queryClient.getQueryData<SessionSummary | null>(sessionKey)
    if (missingSession) {
      expect(exactSession).toBeNull()
    } else {
      expect(exactSession).toMatchObject({
        id: 'session-1',
        status: 'processing',
        pending_directive_count: 1,
      })
    }
    expect(queryClient.getQueryData<SessionTranscriptSummary>(transcriptKey)).toMatchObject({
      id: 'transcript-1',
      status: 'processing',
      pending_directive_count: 1,
    })
  })

  it('keeps committed assistant text in the live overlay without mutating snapshot pages', () => {
    const queryClient = new QueryClient({
      defaultOptions: { queries: { retry: false } },
    })
    const invalidateSpy = vi.spyOn(queryClient, 'invalidateQueries')
    const infiniteEntriesKey = sessionKeys.entriesInfinite('lab-1', 'session-1', 'transcript-1')
    const existingEntry: SessionEntry = {
      id: 'entry-1',
      transcript_id: 'transcript-1',
      seq: 1,
      kind: 'user_message',
      display_text: 'Hello',
      output: {
        type: 'text',
        content: 'Hello',
        metadata: { entry_id: 'entry-1', seq: 1, role: 'user' },
      },
      signals: [],
      created_at: '2026-03-11T00:00:01Z',
    }
    const committed = committedItem('entry-2', 2, {
      case: 'assistantMessage', value: { text: 'Committed response', streamId: 'directive-1:text:0' },
    })
    const committedEntry = committed.entry
    queryClient.setQueryData<InfiniteData<SessionEntry[], unknown>>(
      infiniteEntriesKey,
      { pages: [[existingEntry]], pageParams: [undefined] },
    )

    const wrapper = ({ children }: { children: ReactNode }) => (
      <QueryClientProvider client={queryClient}>{children}</QueryClientProvider>
    )
    renderHook(
      () => useSessionStream('lab-1', 'session-1', 'transcript-1', 'snapshot-cursor'),
      { wrapper },
    )

    latestStreamOptions?.onOpen?.()
    latestStreamOptions?.onMessage?.({
      event: fromJson(SessionStreamPayloadSchema, { assistantTextCommit: { directiveId: 'directive-1', streamId: 'directive-1:text:0', entry: committed.encoded } }),
      resumeToken: '6',
    } as WatchAgentResponse)
    expect(queryClient.getQueryData<SessionEntry[]>(
      sessionKeys.liveEntries('lab-1', 'session-1', 'transcript-1'),
    )).toBeUndefined()

    latestStreamOptions?.onMessage?.({
      event: fromJson(SessionStreamPayloadSchema, { connected: { agentId: 'transcript-1' } }),
      resumeToken: '7',
    } as WatchAgentResponse)
    latestStreamOptions?.onMessage?.({
      event: fromJson(SessionStreamPayloadSchema, { assistantTextCommit: { directiveId: 'directive-1', streamId: 'directive-1:text:0', entry: committed.encoded } }),
      resumeToken: '8',
    } as WatchAgentResponse)

    const infiniteData = queryClient.getQueryData<InfiniteData<SessionEntry[], unknown>>(infiniteEntriesKey)
    expect(infiniteData?.pages[0]).toEqual([existingEntry])
    expect(queryClient.getQueryData<SessionEntry[]>(
      sessionKeys.liveEntries('lab-1', 'session-1', 'transcript-1'),
    )).toEqual([committedEntry])
    expect(invalidateSpy).not.toHaveBeenCalledWith({
      queryKey: sessionKeys.sessions('lab-1'),
      exact: true,
    })
  })

  it('preserves replayed tool calls in the live overlay when reconciliation fails', async () => {
    const queryClient = new QueryClient({
      defaultOptions: { queries: { retry: false } },
    })
    const toolCall = committedItem('entry-tool-1', 3, {
      case: 'toolCall', value: {
        callId: 'stable-call', toolName: 'athena_run_plan', providerCallId: 'tool-use-1',
        input: create(ValueSchema, { kind: { case: 'objectValue', value: { fields: [
          { name: 'action', value: create(ValueSchema, { kind: { case: 'stringValue', value: 'prepare_and_start' } }) },
          { name: 'count', value: create(ValueSchema, { kind: { case: 'integerDecimal', value: '9007199254740993' } }) },
        ] } } }),
      },
    })
    const toolCallEntry = toolCall.entry
    const historyKey = sessionKeys.entriesInfinite('lab-1', 'session-1', 'transcript-1')
    const liveKey = sessionKeys.liveEntries('lab-1', 'session-1', 'transcript-1')
    let historyReads = 0
    const historyObserver = new InfiniteQueryObserver(queryClient, {
      queryKey: historyKey,
      queryFn: async () => {
        historyReads += 1
        if (historyReads === 2) throw new Error('offline')
        return {
          entries: historyReads >= 3 ? [toolCallEntry] : [],
          nextPageToken: null,
        }
      },
      initialPageParam: undefined as string | undefined,
      getNextPageParam: () => undefined,
    })
    const unsubscribeHistory = historyObserver.subscribe(() => undefined)
    await waitFor(() => expect(historyReads).toBe(1))

    const wrapper = ({ children }: { children: ReactNode }) => (
      <QueryClientProvider client={queryClient}>{children}</QueryClientProvider>
    )
    renderHook(
      () => useSessionStream('lab-1', 'session-1', 'transcript-1', 'snapshot-cursor'),
      { wrapper },
    )

    latestStreamOptions?.onOpen?.()
    latestStreamOptions?.onMessage?.({
      event: fromJson(SessionStreamPayloadSchema, { entry: toolCall.encoded }),
      resumeToken: '7',
    } as WatchAgentResponse)
    expect(queryClient.getQueryData<SessionEntry[]>(liveKey)).toEqual([toolCallEntry])

    await act(async () => {
      latestStreamOptions?.onMessage?.({
        event: fromJson(SessionStreamPayloadSchema, { connected: { agentId: 'transcript-1' } }),
        resumeToken: '8',
      } as WatchAgentResponse)
      await Promise.resolve()
    })

    await waitFor(() => {
      expect(historyReads).toBe(2)
      expect(reconnectStream).toHaveBeenCalledOnce()
    })
    expect(queryClient.getQueryData<SessionEntry[]>(liveKey)).toEqual([toolCallEntry])

    latestStreamOptions?.onOpen?.()
    await act(async () => {
      latestStreamOptions?.onMessage?.({
        event: fromJson(SessionStreamPayloadSchema, { connected: { agentId: 'transcript-1' } }),
        resumeToken: '9',
      } as WatchAgentResponse)
      await Promise.resolve()
    })

    await waitFor(() => {
      expect(historyReads).toBe(3)
      expect(historyObserver.getCurrentResult().data?.pages[0].entries).toEqual([toolCallEntry])
      expect(queryClient.getQueryData<SessionEntry[]>(liveKey)).toEqual([])
    })
    unsubscribeHistory()
  })

  it('decodes committed interactions immediately and reconciles replay without changing signed pages', async () => {
    const queryClient = new QueryClient({ defaultOptions: { queries: { retry: false } } })
    const onEntry = vi.fn()
    const liveKey = sessionKeys.liveEntries('lab-1', 'session-1', 'transcript-1')
    const historyKey = sessionKeys.entriesInfinite('lab-1', 'session-1', 'transcript-1')
    const fixtures = [
      committedItem('approval', 7, { case: 'approval', value: { interaction: {
        case: 'request', value: {
          requestId: 'approval-request', kind: AgentApprovalRequestKind.TOOL,
          summary: 'Approve canonical action?', toolName: 'evaluate', ordinal: 1, total: 2,
          parameters: create(ValueSchema, { kind: { case: 'integerDecimal', value: '9007199254740993' } }),
        },
      } } }),
      committedItem('question', 8, { case: 'input', value: { interaction: {
        case: 'request', value: { requestId: 'question-request', ordinal: 1, total: 1,
          questions: [{ questionId: 'target', question: 'Which target?', header: 'Target', allowOther: true }],
        },
      } } }),
      committedItem('interrupt', 9, { case: 'interrupt', value: { reason: 'Stopped by user' } }),
      committedItem('answer', 10, { case: 'input', value: { interaction: {
        case: 'response', value: { requestId: 'question-request', redactedQuestionIds: ['secret'], publicText: 'Credential: [redacted]' },
      } } }),
    ]
    let canonicalHistory: SessionEntry[] = []
    let historyReads = 0
    const observer = new InfiniteQueryObserver(queryClient, {
      queryKey: historyKey,
      queryFn: async () => { historyReads += 1; return { entries: canonicalHistory, nextPageToken: null } },
      initialPageParam: undefined as string | undefined,
      getNextPageParam: () => undefined,
    })
    const unsubscribe = observer.subscribe(() => undefined)
    const wrapper = ({ children }: { children: ReactNode }) => (
      <QueryClientProvider client={queryClient}>{children}</QueryClientProvider>
    )
    renderHook(() => useSessionStream('lab-1', 'session-1', 'transcript-1', 'snapshot-cursor', { onEntry }), { wrapper })
    await waitFor(() => expect(historyReads).toBe(1))
    const emit = (payload: object, id: string) => latestStreamOptions?.onMessage?.({
      event: fromJson(SessionStreamPayloadSchema, payload), resumeToken: id,
    } as WatchAgentResponse)

    latestStreamOptions?.onOpen?.()
    emit({ entry: fixtures[0].encoded }, '11')
    emit({ entry: fixtures[0].encoded }, '11')
    expect(queryClient.getQueryData(liveKey)).toEqual([fixtures[0].entry])
    expect(onEntry).not.toHaveBeenCalled()
    expect(observer.getCurrentResult().data?.pages[0].entries).toEqual([])

    canonicalHistory = [fixtures[0].entry]
    emit({ connected: { agentId: 'transcript-1' } }, '12')
    await waitFor(() => {
      expect(historyReads).toBe(2)
      expect(queryClient.getQueryData(liveKey)).toEqual([])
    })
    for (const [index, fixture] of fixtures.slice(1).entries()) {
      emit({ entry: fixture.encoded }, String(13 + index))
    }
    expect(queryClient.getQueryData(liveKey)).toEqual(fixtures.slice(1).map((item) => item.entry))
    expect(onEntry).toHaveBeenCalledTimes(3)
    expect(historyReads).toBe(2)
    expect(observer.getCurrentResult().data?.pages[0].entries).toEqual([fixtures[0].entry])

    canonicalHistory = fixtures.map((item) => item.entry)
    latestStreamOptions?.onOpen?.()
    for (const fixture of fixtures) emit({ entry: fixture.encoded }, '16')
    emit({ connected: { agentId: 'transcript-1' } }, '17')
    await waitFor(() => {
      expect(historyReads).toBe(3)
      expect(observer.getCurrentResult().data?.pages[0].entries).toEqual(canonicalHistory)
      expect(queryClient.getQueryData(liveKey)).toEqual([])
    })
    expect(onEntry).toHaveBeenCalledTimes(3)
    unsubscribe()
  })

  it('recovers malformed or wrong-Agent committed delivery through typed history', async () => {
    const queryClient = new QueryClient({ defaultOptions: { queries: { retry: false } } })
    const invalidate = vi.spyOn(queryClient, 'invalidateQueries')
    const onEntry = vi.fn()
    const wrapper = ({ children }: { children: ReactNode }) => (
      <QueryClientProvider client={queryClient}>{children}</QueryClientProvider>
    )
    renderHook(() => useSessionStream('lab-1', 'session-1', 'transcript-1', 'snapshot-cursor', { onEntry }), { wrapper })
    const foreign = committedItem('foreign', 1, { case: 'assistantMessage', value: { text: 'private' } }, 'other-agent')
    for (const entry of [{}, foreign.encoded]) {
      latestStreamOptions?.onMessage?.({ event: fromJson(SessionStreamPayloadSchema, { entry: entry }), resumeToken: '2' } as WatchAgentResponse)
    }
    await waitFor(() => expect(invalidate).toHaveBeenCalled())
    expect(onEntry).not.toHaveBeenCalled()
    expect(queryClient.getQueryData(sessionKeys.liveEntries('lab-1', 'session-1', 'transcript-1'))).toBeUndefined()
  })

})
