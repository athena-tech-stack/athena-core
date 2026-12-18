import { agentWire, mutationWire } from '@/test/sessionContracts'
import { QueryClient, QueryClientProvider, type InfiniteData } from '@tanstack/react-query'
import { act, renderHook, waitFor } from '@testing-library/react'
import type { ReactNode } from 'react'
import { beforeEach, describe, expect, it, vi } from 'vitest'

import { api, ApiError } from '../client'
import { AgentItemPageAnchor } from '../generated/proto/athena/session/v1/agent_pb'
import { AgentService } from '../generated/proto/athena/session/v1/session_service_pb'
import {
  useClearSession,
  useCloseSessionTranscript,
  useCreateSessionTranscript,
  usePatchSessionTranscriptModel,
  usePostSessionMessage,
  useRespondToSessionPermissionRequest,
  useRespondToSessionUserInputRequest,
  useResumeSessionTranscript,
  useSessionEntriesInfinite,
  useSessionQueue,
  useSetSessionTranscriptApprovalMode,
  useSessionTranscript,
  useSessionTranscripts,
  useStopSessionTranscript,
} from '../hooks/sessionTranscripts'
import { sessionKeys } from '../sessionKeys'
import type {
  SessionEntry,
  SessionMutationStateResponse,
  SessionSummary,
  SessionTranscriptSummary,
} from '@/types'

const grpcMocks = vi.hoisted(() => ({
  unary: vi.fn(),
}))

function rateLimitedError(): ApiError {
  return new ApiError(429, 'Too Many Requests', {
    failure: {
      kind: 'resource_exhausted',
      code: 'rate_limited',
      message: 'Too many requests.',
      retryable: true,
      certainty: 'known',
    },
  })
}

vi.mock('../grpcWeb', async (importOriginal) => {
  const actual = await importOriginal<typeof import('../grpcWeb')>()
  return {
    ...actual,
    grpcWebUnary: grpcMocks.unary,
  }
})

function buildSessionSummary(overrides: Partial<SessionSummary> = {}): SessionSummary {
  return {
    id: '55555555-5555-5555-5555-555555555555',
    title: 'workspace',
    created_by_user_id: 'user-1',
    status: 'idle',
    authoring_compute_pool_id: null,
    authoring_pool_version: 0,
    pending_directive_count: 1,
    open_transcript_id: 'transcript-1',
    active_runtime: null,
    created_at: '2026-03-22T09:00:00.000000Z',
    last_activity: '2026-03-22T09:01:00.000000Z',
    ...overrides,
  }
}

function buildTranscriptSummary(
  overrides: Partial<SessionTranscriptSummary> = {},
): SessionTranscriptSummary {
  return {
    id: 'transcript-1',
    session_id: '55555555-5555-5555-5555-555555555555',
    ordinal: 1,
    display_name: 'Agent 1',
    starter_preview: 'continue',
    is_open: true,
    status: 'idle',
    pending_directive_count: 1,
    model_route_id: 'route-claude-3.7',
    approval_mode: 'skip',
    active_runtime: null,
    created_at: '2026-03-22T09:00:00.000000Z',
    ended_at: null,
    ...overrides,
  }
}

function buildSessionEntry(overrides: Partial<SessionEntry> = {}): SessionEntry {
  return {
    id: 'entry-1',
    transcript_id: 'transcript-1',
    seq: 1,
    kind: 'assistant_text',
    display_text: 'Done',
    output: {
      type: 'text',
      content: 'Done',
      metadata: { entry_id: 'entry-1', seq: 1, role: 'assistant' },
    },
    signals: [],
    created_at: '2026-03-22T09:00:00.000000Z',
    ...overrides,
  }
}

describe('session transcript hooks', () => {
  beforeEach(() => {
    vi.clearAllMocks()
  })

  it('enables transcript list, detail, and queue queries only with complete identities', async () => {
    const queryClient = new QueryClient({
      defaultOptions: { queries: { retry: false } },
    })
    const transcript = buildTranscriptSummary()
    const queue: SessionQueueSummary = {
      pending_count: 0,
      manual_pending_count: 0,
      auto_pending_count: 0,
      groups: [],
    }
    const getSpy = vi.spyOn(api, 'get').mockImplementation(((path: string) => {
      if (path.endsWith('/queue')) return Promise.resolve(queue)
      if (path.endsWith('/transcript-1')) return Promise.resolve(agentWire(transcript))
      return Promise.resolve(([transcript]).map(agentWire))
    }) as typeof api.get)
    const wrapper = ({ children }: { children: ReactNode }) => (
      <QueryClientProvider client={queryClient}>{children}</QueryClientProvider>
    )
    const { result, rerender } = renderHook(
      ({ sessionId, transcriptId }: {
        sessionId: string | null
        transcriptId: string | null
      }) => ({
        transcripts: useSessionTranscripts('lab-1', sessionId),
        transcript: useSessionTranscript('lab-1', sessionId, transcriptId),
        queue: useSessionQueue('lab-1', sessionId, transcriptId),
      }),
      {
        wrapper,
        initialProps: { sessionId: null, transcriptId: null },
      },
    )

    expect(getSpy).not.toHaveBeenCalled()

    rerender({
      sessionId: '55555555-5555-5555-5555-555555555555',
      transcriptId: 'transcript-1',
    })

    await waitFor(() => {
      expect(result.current.transcripts.data).toEqual([transcript])
      expect(result.current.transcript.data).toEqual(transcript)
      expect(result.current.queue.data).toEqual(queue)
    })
    expect(getSpy.mock.calls.map(([path]) => path)).toEqual(expect.arrayContaining([
      '/v1/labs/lab-1/sessions/55555555-5555-5555-5555-555555555555/agents',
      '/v1/labs/lab-1/sessions/55555555-5555-5555-5555-555555555555/agents/transcript-1',
      '/labs/lab-1/sessions/55555555-5555-5555-5555-555555555555/agents/transcript-1/queue',
    ]))
  })

  it('loads the latest Agent page, follows its opaque cursor, and keeps the snapshot stream head', async () => {
    const queryClient = new QueryClient({
      defaultOptions: { queries: { retry: false } },
    })
    grpcMocks.unary.mockReset()
    grpcMocks.unary
      .mockResolvedValueOnce({
        items: [{
          id: 'entry-10',
          agentId: 'transcript-1',
          sequence: 10n,
          createdAt: { seconds: 1_774_173_600n, nanos: 0 },
          content: {
            case: 'assistantMessage',
            value: { text: 'newest' },
          },
        }],
        page: { nextPageToken: 'cip2.opaque-snapshot' },
        streamCursor: 'ssc1.snapshot-head',
      })
      .mockResolvedValueOnce({
        items: [{
          id: 'entry-5',
          agentId: 'transcript-1',
          sequence: 5n,
          createdAt: { seconds: 1_774_173_500n, nanos: 0 },
          content: {
            case: 'assistantMessage',
            value: { text: 'older' },
          },
        }],
        page: {},
      })
    const wrapper = ({ children }: { children: ReactNode }) => (
      <QueryClientProvider client={queryClient}>{children}</QueryClientProvider>
    )
    const { result } = renderHook(
      () => useSessionEntriesInfinite(
        'lab-1',
        '55555555-5555-5555-5555-555555555555',
        'transcript-1',
        2,
      ),
      { wrapper },
    )

    await waitFor(() => {
      expect(result.current.data?.pages[0]?.entries[0]?.seq).toBe(10)
    })
    expect(result.current.liveEntries).toEqual([])
    expect(result.current.streamCursor).toBe('ssc1.snapshot-head')

    await act(async () => {
      await result.current.fetchNextPage()
    })
    await waitFor(() => {
      expect(result.current.data?.pages).toHaveLength(2)
    })

    expect(grpcMocks.unary.mock.calls[0]?.slice(0, 2)).toEqual([
      AgentService.method.listAgentItems,
      {
        agentId: 'transcript-1',
        pageAnchor: AgentItemPageAnchor.LATEST,
        page: { pageSize: 2 },
      },
    ])
    expect(grpcMocks.unary.mock.calls[1]?.slice(0, 2)).toEqual([
      AgentService.method.listAgentItems,
      {
        agentId: 'transcript-1',
        pageAnchor: AgentItemPageAnchor.LATEST,
        page: { pageSize: 2, pageToken: 'cip2.opaque-snapshot' },
      },
    ])
    expect(result.current.data?.pages.map((page) => page.entries[0]?.seq)).toEqual([10, 5])
    expect(result.current.streamCursor).toBe('ssc1.snapshot-head')
  })

  it('lets the ordinary read policy retry the initial Agent snapshot', async () => {
    const queryClient = new QueryClient({
      defaultOptions: { queries: { retry: 1, retryDelay: 0 } },
    })
    grpcMocks.unary
      .mockRejectedValueOnce(new TypeError('temporary transport failure'))
      .mockResolvedValueOnce({
        items: [],
        page: {},
        streamCursor: 'ssc1.snapshot-head',
      })
    const wrapper = ({ children }: { children: ReactNode }) => (
      <QueryClientProvider client={queryClient}>{children}</QueryClientProvider>
    )

    const { result } = renderHook(
      () => useSessionEntriesInfinite(
        'lab-1',
        '55555555-5555-5555-5555-555555555555',
        'transcript-1',
      ),
      { wrapper },
    )

    await waitFor(() => expect(result.current.isSuccess).toBe(true))
    expect(grpcMocks.unary).toHaveBeenCalledTimes(2)
    expect(result.current.streamCursor).toBe('ssc1.snapshot-head')
  })

  it('resumes and closes an Agent while reconciling the list and owning session caches', async () => {
    const queryClient = new QueryClient({
      defaultOptions: { mutations: { retry: false } },
    })
    const sessionId = '55555555-5555-5555-5555-555555555555'
    const resumed = buildTranscriptSummary({
      id: 'transcript-2',
      ordinal: 2,
      display_name: 'Agent 2',
    })
    const closed = { ...resumed, is_open: false, ended_at: '2026-03-22T10:00:00.000000Z' }
    const closedSession = buildSessionSummary({
      open_transcript_id: null,
      pending_directive_count: 0,
    })
    const postSpy = vi.spyOn(api, 'post')
      .mockResolvedValueOnce(agentWire(resumed))
      .mockResolvedValueOnce(mutationWire({
        status: 'closed',
        session: closedSession,
        transcript: closed,
      }))
    queryClient.setQueryData(sessionKeys.sessions('lab-1'), [buildSessionSummary()])
    queryClient.setQueryData(sessionKeys.transcripts('lab-1', sessionId), [
      buildTranscriptSummary({ id: 'transcript-3', ordinal: 3, display_name: 'Agent 3' }),
    ])
    const invalidateSpy = vi.spyOn(queryClient, 'invalidateQueries')
    const wrapper = ({ children }: { children: ReactNode }) => (
      <QueryClientProvider client={queryClient}>{children}</QueryClientProvider>
    )
    const { result } = renderHook(() => ({
      resume: useResumeSessionTranscript(),
      close: useCloseSessionTranscript(),
    }), { wrapper })

    await result.current.resume.mutateAsync({
      labId: 'lab-1',
      sessionId,
      transcriptId: 'transcript-1',
      operationId: 'operation-resume',
    })

    expect(queryClient.getQueryData<SessionTranscriptSummary[]>(
      sessionKeys.transcripts('lab-1', sessionId),
    )?.map((item) => item.id)).toEqual(['transcript-2', 'transcript-3'])
    expect(queryClient.getQueryData<SessionSummary[]>(sessionKeys.sessions('lab-1'))?.[0]).toMatchObject({
      open_transcript_id: 'transcript-2',
      active_runtime: null,
    })

    await result.current.close.mutateAsync({
      labId: 'lab-1',
      sessionId,
      transcriptId: 'transcript-2',
      operationId: 'operation-close',
    })

    expect(postSpy).toHaveBeenNthCalledWith(
      1,
      `/labs/lab-1/sessions/${sessionId}/agents/transcript-1/resume`,
      { operation_id: 'operation-resume' },
    )
    expect(postSpy).toHaveBeenNthCalledWith(
      2,
      `/labs/lab-1/sessions/${sessionId}/agents/transcript-2/close`,
      { operation_id: 'operation-close' },
    )
    expect(queryClient.getQueryData<SessionTranscriptSummary[]>(
      sessionKeys.transcripts('lab-1', sessionId),
    )?.find((item) => item.id === 'transcript-2')).toEqual(closed)
    expect(queryClient.getQueryData<SessionSummary[]>(sessionKeys.sessions('lab-1'))?.[0]).toEqual(closedSession)
    expect(invalidateSpy).toHaveBeenCalledWith({
      queryKey: sessionKeys.queue('lab-1', sessionId, 'transcript-2'),
    })
  })

  it('clears history for both the archived and replacement Agent and closes the old list item', async () => {
    const queryClient = new QueryClient({
      defaultOptions: {
        queries: { retry: false },
        mutations: { retry: false },
      },
    })
    const sessionId = '55555555-5555-5555-5555-555555555555'
    const oldEntry = buildSessionEntry()
    const newEntry = buildSessionEntry({ id: 'entry-2', transcript_id: 'transcript-2', seq: 2 })
    const replacement = buildTranscriptSummary({
      id: 'transcript-2',
      ordinal: 2,
      display_name: 'Agent 2',
      pending_directive_count: 0,
    })
    const clearedSession = buildSessionSummary({
      open_transcript_id: 'transcript-2',
      status: 'idle',
      pending_directive_count: 0,
    })
    vi.spyOn(api, 'post').mockResolvedValue(mutationWire({
      status: 'cleared',
      session: clearedSession,
      transcript: replacement,
    }))
    queryClient.setQueryData(sessionKeys.sessions('lab-1'), [buildSessionSummary({ status: 'processing' })])
    queryClient.setQueryData(sessionKeys.transcripts('lab-1', sessionId), [buildTranscriptSummary()])
    queryClient.setQueryData(
      sessionKeys.entriesInfinite('lab-1', sessionId, 'transcript-1'),
      {
        pages: [{ entries: [oldEntry], nextPageToken: null, streamCursor: null }],
        pageParams: [undefined],
      } satisfies InfiniteData<{
        entries: SessionEntry[]
        nextPageToken: string | null
        streamCursor: string | null
      }>,
    )
    queryClient.setQueryData(
      sessionKeys.entriesInfinite('lab-1', sessionId, 'transcript-2'),
      {
        pages: [{ entries: [newEntry], nextPageToken: null, streamCursor: null }],
        pageParams: [undefined],
      } satisfies InfiniteData<{
        entries: SessionEntry[]
        nextPageToken: string | null
        streamCursor: string | null
      }>,
    )
    const wrapper = ({ children }: { children: ReactNode }) => (
      <QueryClientProvider client={queryClient}>{children}</QueryClientProvider>
    )
    const { result } = renderHook(() => useClearSession(), { wrapper })

    await result.current.mutateAsync({
      labId: 'lab-1',
      sessionId,
      transcriptId: 'transcript-1',
      operationId: 'operation-clear',
    })

    expect(queryClient.getQueryData(
      sessionKeys.entriesInfinite('lab-1', sessionId, 'transcript-1'),
    )).toBeUndefined()
    expect(queryClient.getQueryData(
      sessionKeys.entriesInfinite('lab-1', sessionId, 'transcript-2'),
    )).toBeUndefined()
    expect(queryClient.getQueryData<SessionEntry[]>(
      sessionKeys.liveEntries('lab-1', sessionId, 'transcript-1'),
    )).toEqual([])
    expect(queryClient.getQueryData<SessionEntry[]>(
      sessionKeys.liveEntries('lab-1', sessionId, 'transcript-2'),
    )).toEqual([])
    expect(queryClient.getQueryData<SessionTranscriptSummary[]>(
      sessionKeys.transcripts('lab-1', sessionId),
    )).toEqual([
      expect.objectContaining({ id: 'transcript-1', is_open: false, ended_at: expect.any(String) }),
      replacement,
    ])
    expect(queryClient.getQueryData<SessionSummary[]>(sessionKeys.sessions('lab-1'))?.[0]).toEqual(clearedSession)
  })

  it('reconciles user-input and permission responses into canonical session state', async () => {
    const queryClient = new QueryClient({
      defaultOptions: { mutations: { retry: false } },
    })
    const sessionId = '55555555-5555-5555-5555-555555555555'
    const userInputState: SessionMutationStateResponse = {
      status: 'accepted',
      session: buildSessionSummary({ pending_directive_count: 1 }),
      transcript: buildTranscriptSummary({ pending_directive_count: 1 }),
    }
    const permissionState: SessionMutationStateResponse = {
      status: 'accepted',
      session: buildSessionSummary({ pending_directive_count: 0 }),
      transcript: buildTranscriptSummary({ pending_directive_count: 0 }),
    }
    const postSpy = vi.spyOn(api, 'post')
      .mockResolvedValueOnce(mutationWire(userInputState))
      .mockResolvedValueOnce(mutationWire(permissionState))
    const invalidateSpy = vi.spyOn(queryClient, 'invalidateQueries')
    const wrapper = ({ children }: { children: ReactNode }) => (
      <QueryClientProvider client={queryClient}>{children}</QueryClientProvider>
    )
    const { result } = renderHook(() => ({
      userInput: useRespondToSessionUserInputRequest(),
      permission: useRespondToSessionPermissionRequest(),
    }), { wrapper })

    await result.current.userInput.mutateAsync({
      labId: 'lab-1',
      sessionId,
      transcriptId: 'transcript-1',
      requestId: 'question-1',
      idempotencyKey: 'input-response-1',
      answers: { choice: ['alpha', 'beta'] },
    })
    await result.current.permission.mutateAsync({
      labId: 'lab-1',
      sessionId,
      transcriptId: 'transcript-1',
      requestId: 'permission-1',
      idempotencyKey: 'permission-response-1',
      approved: true,
    })

    expect(postSpy).toHaveBeenNthCalledWith(
      1,
      `/labs/lab-1/sessions/${sessionId}/agents/transcript-1/user-input-requests/question-1/respond`,
      {
        idempotency_key: 'input-response-1',
        answers: { choice: ['alpha', 'beta'] },
      },
    )
    expect(postSpy).toHaveBeenNthCalledWith(
      2,
      `/labs/lab-1/sessions/${sessionId}/agents/transcript-1/permission-requests/permission-1/respond`,
      {
        idempotency_key: 'permission-response-1',
        approved: true,
      },
    )
    expect(queryClient.getQueryData<SessionSummary[]>(sessionKeys.sessions('lab-1'))?.[0]).toEqual(
      permissionState.session,
    )
    expect(queryClient.getQueryData<SessionTranscriptSummary[]>(
      sessionKeys.transcripts('lab-1', sessionId),
    )?.[0]).toEqual(permissionState.transcript)
    expect(invalidateSpy).toHaveBeenCalledTimes(2)
    expect(invalidateSpy).toHaveBeenLastCalledWith({
      queryKey: sessionKeys.queue('lab-1', sessionId, 'transcript-1'),
    })
  })

  it('creates an agent with one explicit canonical model selection', async () => {
    const queryClient = new QueryClient({
      defaultOptions: { mutations: { retry: false } },
    })
    const postSpy = vi.spyOn(api, 'post').mockResolvedValue(agentWire(buildTranscriptSummary({
      id: 'transcript-2',
      ordinal: 2,
    })))
    const wrapper = ({ children }: { children: ReactNode }) => (
      <QueryClientProvider client={queryClient}>{children}</QueryClientProvider>
    )
    const { result } = renderHook(() => useCreateSessionTranscript(), { wrapper })

    await result.current.mutateAsync({
      labId: 'lab-1',
      sessionId: '55555555-5555-5555-5555-555555555555',
      idempotencyKey: '77777777-7777-7777-7777-777777777777',
      modelRouteId: 'route-claude-3.7',
      approvalMode: 'ask',
    })

    expect(postSpy).toHaveBeenCalledWith(
      '/labs/lab-1/sessions/55555555-5555-5555-5555-555555555555/agents',
      {
        idempotency_key: '77777777-7777-7777-7777-777777777777',
        model_route_id: 'route-claude-3.7',
        approval_mode: 'ask',
      },
    )
  })

  it('patches an agent to one exact model route', async () => {
    const queryClient = new QueryClient({
      defaultOptions: { mutations: { retry: false } },
    })
    const patchSpy = vi.spyOn(api, 'patch').mockResolvedValue(mutationWire({
      status: 'updated',
      session: buildSessionSummary(),
      transcript: buildTranscriptSummary({ model_route_id: 'route-gpt-5' }),
    }))
    const wrapper = ({ children }: { children: ReactNode }) => (
      <QueryClientProvider client={queryClient}>{children}</QueryClientProvider>
    )
    const { result } = renderHook(() => usePatchSessionTranscriptModel(), { wrapper })

    await result.current.mutateAsync({
      labId: 'lab-1',
      sessionId: '55555555-5555-5555-5555-555555555555',
      transcriptId: 'transcript-1',
      idempotencyKey: '77777777-7777-7777-7777-777777777777',
      modelRouteId: 'route-gpt-5',
    })

    expect(patchSpy).toHaveBeenCalledWith(
      '/labs/lab-1/sessions/55555555-5555-5555-5555-555555555555/agents/transcript-1',
      {
        idempotency_key: '77777777-7777-7777-7777-777777777777',
        model_route_id: 'route-gpt-5',
      },
    )
  })

  it('optimistically owns Agent permission mode and rolls back a failed write', async () => {
    const queryClient = new QueryClient({
      defaultOptions: { mutations: { retry: false } },
    })
    const sessionId = '55555555-5555-5555-5555-555555555555'
    const transcriptId = 'transcript-1'
    const transcript = buildTranscriptSummary()
    queryClient.setQueryData(sessionKeys.transcripts('lab-1', sessionId), [transcript])
    queryClient.setQueryData(
      sessionKeys.transcript('lab-1', sessionId, transcriptId),
      transcript,
    )
    const cancelQueriesSpy = vi.spyOn(queryClient, 'cancelQueries')

    let rejectPut: ((reason?: unknown) => void) | undefined
    vi.spyOn(api, 'put').mockImplementation(() => new Promise((_resolve, reject) => {
      rejectPut = reject
    }))
    const wrapper = ({ children }: { children: ReactNode }) => (
      <QueryClientProvider client={queryClient}>{children}</QueryClientProvider>
    )
    const { result } = renderHook(() => useSetSessionTranscriptApprovalMode(), { wrapper })

    let mutation!: Promise<SessionMutationStateResponse>
    act(() => {
      mutation = result.current.mutateAsync({
        labId: 'lab-1',
        sessionId,
        transcriptId,
        idempotencyKey: '77777777-7777-7777-7777-777777777777',
        approvalMode: 'ask',
      })
    })
    await vi.waitFor(() => {
      expect(queryClient.getQueryData<SessionTranscriptSummary[]>(
        sessionKeys.transcripts('lab-1', sessionId),
      )?.[0].approval_mode).toBe('ask')
      expect(queryClient.getQueryData<SessionTranscriptSummary>(
        sessionKeys.transcript('lab-1', sessionId, transcriptId),
      )?.approval_mode).toBe('ask')
    })
    expect(cancelQueriesSpy).toHaveBeenCalledWith({
      queryKey: sessionKeys.transcripts('lab-1', sessionId),
      exact: true,
    })
    expect(cancelQueriesSpy).toHaveBeenCalledWith({
      queryKey: sessionKeys.transcript('lab-1', sessionId, transcriptId),
      exact: true,
    })

    rejectPut?.(new Error('write failed'))
    await expect(mutation).rejects.toThrow('write failed')
    expect(queryClient.getQueryData<SessionTranscriptSummary[]>(
      sessionKeys.transcripts('lab-1', sessionId),
    )?.[0].approval_mode).toBe('skip')
    expect(queryClient.getQueryData<SessionTranscriptSummary>(
      sessionKeys.transcript('lab-1', sessionId, transcriptId),
    )?.approval_mode).toBe('skip')
  })

  it('reconciles the exact Agent cache with the canonical permission-mode response', async () => {
    const queryClient = new QueryClient({
      defaultOptions: { mutations: { retry: false } },
    })
    const sessionId = '55555555-5555-5555-5555-555555555555'
    const transcriptId = 'transcript-1'
    const transcript = buildTranscriptSummary()
    queryClient.setQueryData(sessionKeys.transcripts('lab-1', sessionId), [transcript])
    queryClient.setQueryData(sessionKeys.transcript('lab-1', sessionId, transcriptId), transcript)
    const canonicalTranscript = buildTranscriptSummary({
      approval_mode: 'ask',
      display_name: 'Canonical Agent',
    })
    vi.spyOn(api, 'put').mockResolvedValue(mutationWire({
      status: 'updated',
      session: buildSessionSummary(),
      transcript: canonicalTranscript,
    }))
    const wrapper = ({ children }: { children: ReactNode }) => (
      <QueryClientProvider client={queryClient}>{children}</QueryClientProvider>
    )
    const { result } = renderHook(() => useSetSessionTranscriptApprovalMode(), { wrapper })

    await result.current.mutateAsync({
      labId: 'lab-1',
      sessionId,
      transcriptId,
      idempotencyKey: '77777777-7777-7777-7777-777777777777',
      approvalMode: 'ask',
    })

    expect(queryClient.getQueryData<SessionTranscriptSummary>(
      sessionKeys.transcript('lab-1', sessionId, transcriptId),
    )).toEqual(canonicalTranscript)
    expect(queryClient.getQueryData<SessionTranscriptSummary[]>(
      sessionKeys.transcripts('lab-1', sessionId),
    )?.[0]).toEqual(canonicalTranscript)
  })

  it('creates the first agent without a source agent or model', async () => {
    const queryClient = new QueryClient({
      defaultOptions: { mutations: { retry: false } },
    })
    const postSpy = vi.spyOn(api, 'post').mockResolvedValue(agentWire(buildTranscriptSummary()))
    const wrapper = ({ children }: { children: ReactNode }) => (
      <QueryClientProvider client={queryClient}>{children}</QueryClientProvider>
    )
    const { result } = renderHook(() => useCreateSessionTranscript(), { wrapper })

    await result.current.mutateAsync({
      labId: 'lab-1',
      sessionId: '55555555-5555-5555-5555-555555555555',
      idempotencyKey: '77777777-7777-7777-7777-777777777777',
    })

    expect(postSpy).toHaveBeenCalledWith(
      '/labs/lab-1/sessions/55555555-5555-5555-5555-555555555555/agents',
      {
        idempotency_key: '77777777-7777-7777-7777-777777777777',
      },
    )
  })

  it.each([false, true])('keeps acceptance successful when snapshot refresh fails: %s', async (refreshFails) => {
    const queryClient = new QueryClient({ defaultOptions: { queries: { retry: false } } })
    grpcMocks.unary.mockResolvedValue({ items: [] })
    const post = vi.spyOn(api, 'post').mockResolvedValue({
      id: 'receipt-1', agent_id: 'transcript-1', accepted_at: '2026-03-22T09:00:00.000000Z',
    })
    const wrapper = ({ children }: { children: ReactNode }) => (
      <QueryClientProvider client={queryClient}>{children}</QueryClientProvider>
    )
    const { result } = renderHook(() => ({
      entries: useSessionEntriesInfinite('lab-1', 'session-1', 'transcript-1'),
      send: usePostSessionMessage(),
    }), { wrapper })
    await waitFor(() => expect(result.current.entries.isSuccess).toBe(true))
    if (refreshFails) grpcMocks.unary.mockRejectedValueOnce(new Error('snapshot unavailable'))
    await act(async () => {
      await expect(result.current.send.mutateAsync({
        labId: 'lab-1', sessionId: 'session-1', transcriptId: 'transcript-1',
        idempotencyKey: 'send-1', content: 'hello',
      })).resolves.toMatchObject({ id: 'receipt-1' })
    })
    await waitFor(() => expect(grpcMocks.unary).toHaveBeenCalledTimes(2))
    await waitFor(() => expect(result.current.entries.isFetching).toBe(false))
    expect(result.current.entries.isError).toBe(refreshFails)
    expect(result.current.send.isSuccess).toBe(true)
    expect(post).toHaveBeenCalledTimes(1)
  })

  it('refreshes the canonical Agent snapshot after acceptance', async () => {
    const queryClient = new QueryClient({
      defaultOptions: {
        queries: { retry: false },
        mutations: { retry: false },
      },
    })
    const invalidateSpy = vi.spyOn(queryClient, 'invalidateQueries')
    const postSpy = vi.spyOn(api, 'post').mockResolvedValue({
      id: 'directive-1',
      agent_id: 'transcript-1',
      accepted_at: '2026-03-22T09:00:00.000000Z',
    })

    const wrapper = ({ children }: { children: ReactNode }) => (
      <QueryClientProvider client={queryClient}>{children}</QueryClientProvider>
    )
    const { result } = renderHook(() => usePostSessionMessage(), { wrapper })

    await result.current.mutateAsync({
      labId: 'lab-1',
      sessionId: '55555555-5555-5555-5555-555555555555',
      transcriptId: 'transcript-1',
      idempotencyKey: '77777777-7777-7777-7777-777777777777',
      content: 'continue',
    })

    expect(postSpy).toHaveBeenCalledWith(
      '/labs/lab-1/sessions/55555555-5555-5555-5555-555555555555/agents/transcript-1/messages',
      {
        idempotency_key: '77777777-7777-7777-7777-777777777777',
        content: 'continue',
        attachments: [],
      },
    )
    expect(invalidateSpy).toHaveBeenCalledWith({
      queryKey: sessionKeys.queue('lab-1', '55555555-5555-5555-5555-555555555555', 'transcript-1'),
    })
    expect(invalidateSpy).not.toHaveBeenCalledWith({
      queryKey: sessionKeys.liveEntries('lab-1', '55555555-5555-5555-5555-555555555555', 'transcript-1'),
      exact: true,
    })
    expect(invalidateSpy).toHaveBeenCalledWith({
      queryKey: sessionKeys.entriesInfiniteRoot('lab-1', '55555555-5555-5555-5555-555555555555', 'transcript-1'),
      exact: false,
      refetchType: 'active',
    }, { throwOnError: true })
  })

  it.each([
    {
      source: 'a lost HTTP response',
      error: new TypeError('response connection closed'),
    },
    {
      source: 'a canonical unknown outcome',
      error: new ApiError(500, 'Internal Server Error', {
        failure: {
          kind: 'internal',
          code: 'internal',
          message: 'storage operation failed',
          retryable: false,
          certainty: 'unknown',
        },
      }),
    },
  ])('replays $source once with the same message identity', async ({ error }) => {
    const queryClient = new QueryClient({
      defaultOptions: {
        queries: { retry: false },
        mutations: { retry: false },
      },
    })
    const postSpy = vi.spyOn(api, 'post')
      .mockRejectedValueOnce(error)
      .mockResolvedValueOnce({
        id: 'directive-1',
        agent_id: 'transcript-1',
        accepted_at: '2026-03-22T09:00:00.000000Z',
      })

    const wrapper = ({ children }: { children: ReactNode }) => (
      <QueryClientProvider client={queryClient}>{children}</QueryClientProvider>
    )
    const { result } = renderHook(() => usePostSessionMessage(), { wrapper })

    const receipt = await result.current.mutateAsync({
      labId: 'lab-1',
      sessionId: '55555555-5555-5555-5555-555555555555',
      transcriptId: 'transcript-1',
      idempotencyKey: '77777777-7777-7777-7777-777777777777',
      content: 'continue',
    })

    expect(receipt.id).toBe('directive-1')
    expect(postSpy).toHaveBeenCalledTimes(2)
    expect(postSpy.mock.calls[1]).toEqual(postSpy.mock.calls[0])
  })

  it.each(['ambiguous', 'rejected'])('refreshes the Agent after a %s replay', async (outcome) => {
    const queryClient = new QueryClient({
      defaultOptions: {
        queries: { retry: false },
        mutations: { retry: false },
      },
    })
    const firstError = new TypeError('response connection closed')
    const replayError = outcome === 'rejected'
      ? rateLimitedError()
      : new ApiError(500, 'Internal Server Error', {
        failure: {
          kind: 'internal',
          code: 'command_outcome_ambiguous',
          message: 'The message outcome is still unknown.',
          retryable: false,
          certainty: 'unknown',
        },
      })
    const postSpy = vi.spyOn(api, 'post')
      .mockRejectedValueOnce(firstError)
      .mockRejectedValueOnce(replayError)
    const invalidateSpy = vi.spyOn(queryClient, 'invalidateQueries')
    const wrapper = ({ children }: { children: ReactNode }) => (
      <QueryClientProvider client={queryClient}>{children}</QueryClientProvider>
    )
    const { result } = renderHook(() => usePostSessionMessage(), { wrapper })
    const request = {
      labId: 'lab-1',
      sessionId: '55555555-5555-5555-5555-555555555555',
      transcriptId: 'transcript-1',
      idempotencyKey: '77777777-7777-7777-7777-777777777777',
      content: 'continue',
    }

    await expect(result.current.mutateAsync(request)).rejects.toBe(
      outcome === 'rejected' ? firstError : replayError,
    )

    expect(postSpy).toHaveBeenCalledTimes(2)
    expect(postSpy.mock.calls[1]).toEqual(postSpy.mock.calls[0])
    expect(invalidateSpy).toHaveBeenCalledWith({
      queryKey: sessionKeys.queue(
        request.labId, request.sessionId, request.transcriptId,
      ),
    })
    expect(invalidateSpy).toHaveBeenCalledWith({
      queryKey: sessionKeys.entriesInfiniteRoot(
        request.labId, request.sessionId, request.transcriptId,
      ),
      exact: false,
      refetchType: 'active',
    }, { throwOnError: true })
  })

  it('does not replay or refresh a message rejected on its first attempt', async () => {
    const queryClient = new QueryClient({
      defaultOptions: { mutations: { retry: false } },
    })
    const rejection = rateLimitedError()
    const postSpy = vi.spyOn(api, 'post').mockRejectedValueOnce(rejection)
    const invalidateSpy = vi.spyOn(queryClient, 'invalidateQueries')
    const wrapper = ({ children }: { children: ReactNode }) => (
      <QueryClientProvider client={queryClient}>{children}</QueryClientProvider>
    )
    const { result } = renderHook(() => usePostSessionMessage(), { wrapper })

    await expect(result.current.mutateAsync({
      labId: 'lab-1',
      sessionId: '55555555-5555-5555-5555-555555555555',
      transcriptId: 'transcript-1',
      idempotencyKey: '77777777-7777-7777-7777-777777777777',
      content: 'continue',
    })).rejects.toBe(rejection)

    expect(postSpy).toHaveBeenCalledTimes(1)
    expect(invalidateSpy).not.toHaveBeenCalled()
  })

  it('leaves message state and entries to the canonical session stream', async () => {
    const queryClient = new QueryClient({
      defaultOptions: {
        queries: { retry: false },
        mutations: { retry: false },
      },
    })
    const sessionId = '55555555-5555-5555-5555-555555555555'
    queryClient.setQueryData(sessionKeys.sessions('lab-1'), [buildSessionSummary({ status: 'idle' })])
    queryClient.setQueryData(sessionKeys.transcripts('lab-1', sessionId), [buildTranscriptSummary({ status: 'idle' })])
    vi.spyOn(api, 'post').mockResolvedValue({
      id: 'directive-1',
      agent_id: 'transcript-1',
      accepted_at: '2026-03-22T09:00:00.000000Z',
    })
    const wrapper = ({ children }: { children: ReactNode }) => (
      <QueryClientProvider client={queryClient}>{children}</QueryClientProvider>
    )
    const { result } = renderHook(() => usePostSessionMessage(), { wrapper })

    await result.current.mutateAsync({
      labId: 'lab-1',
      sessionId,
      transcriptId: 'transcript-1',
      idempotencyKey: '77777777-7777-7777-7777-777777777777',
      content: 'continue',
    })

    expect(queryClient.getQueryData<SessionEntry[]>(
      sessionKeys.liveEntries('lab-1', sessionId, 'transcript-1'),
    )).toBeUndefined()
    expect(queryClient.getQueryData<SessionSummary[]>(sessionKeys.sessions('lab-1'))?.[0]).toMatchObject({
      status: 'idle',
    })
    expect(queryClient.getQueryData<SessionTranscriptSummary[]>(
      sessionKeys.transcripts('lab-1', sessionId),
    )?.[0]).toMatchObject({
      status: 'idle',
    })
  })

  it('stops one exact Agent with a caller-stable idempotency key', async () => {
    const queryClient = new QueryClient({
      defaultOptions: { mutations: { retry: false } },
    })
    const postSpy = vi.spyOn(api, 'post').mockResolvedValue({
      directive_id: '88888888-8888-4888-8888-888888888888',
      event_id: '99999999-9999-4999-8999-999999999999',
      accepted_at: '2026-07-30T12:00:00.000000Z',
      had_active_work: true,
      agent_status: 'processing',
    })
    const wrapper = ({ children }: { children: ReactNode }) => (
      <QueryClientProvider client={queryClient}>{children}</QueryClientProvider>
    )
    const { result } = renderHook(() => useStopSessionTranscript(), { wrapper })

    await result.current.mutateAsync({
      labId: 'lab-1',
      sessionId: '55555555-5555-5555-5555-555555555555',
      transcriptId: 'transcript-1',
      idempotencyKey: '77777777-7777-4777-8777-777777777777',
      reason: 'Stop this turn',
    })

    expect(postSpy).toHaveBeenCalledWith(
      '/labs/lab-1/sessions/55555555-5555-5555-5555-555555555555/agents/transcript-1/stop',
      {
        idempotency_key: '77777777-7777-4777-8777-777777777777',
        reason: 'Stop this turn',
      },
    )
  })

  it.each(['ambiguous', 'rejected'])('refreshes the Agent after a %s Stop replay', async (outcome) => {
    const queryClient = new QueryClient({
      defaultOptions: { mutations: { retry: false } },
    })
    const firstError = new TypeError('response connection closed')
    const replayError = outcome === 'rejected'
      ? rateLimitedError()
      : new ApiError(500, 'Internal Server Error', {
        failure: {
          kind: 'internal',
          code: 'command_outcome_ambiguous',
          message: 'The Stop outcome is still unknown.',
          retryable: false,
          certainty: 'unknown',
        },
      })
    const postSpy = vi.spyOn(api, 'post')
      .mockRejectedValueOnce(firstError)
      .mockRejectedValueOnce(replayError)
    const invalidateSpy = vi.spyOn(queryClient, 'invalidateQueries')
    const wrapper = ({ children }: { children: ReactNode }) => (
      <QueryClientProvider client={queryClient}>{children}</QueryClientProvider>
    )
    const { result } = renderHook(() => useStopSessionTranscript(), { wrapper })

    const request = {
      labId: 'lab-1',
      sessionId: '55555555-5555-5555-5555-555555555555',
      transcriptId: 'transcript-1',
      idempotencyKey: '77777777-7777-4777-8777-777777777777',
      reason: 'Stop this turn',
    }

    await expect(result.current.mutateAsync(request)).rejects.toBe(
      outcome === 'rejected' ? firstError : replayError,
    )

    expect(postSpy).toHaveBeenCalledTimes(2)
    expect(postSpy.mock.calls[1]).toEqual(postSpy.mock.calls[0])
    expect(invalidateSpy).toHaveBeenCalledWith({
      queryKey: sessionKeys.sessions(request.labId),
      exact: true,
    })
    expect(invalidateSpy).toHaveBeenCalledWith({
      queryKey: sessionKeys.entriesInfiniteRoot(
        request.labId, request.sessionId, request.transcriptId,
      ),
      exact: false,
      refetchType: 'active',
    }, { throwOnError: true })
  })

  it('replays ambiguous question and approval responses with their original identities', async () => {
    const queryClient = new QueryClient({
      defaultOptions: { mutations: { retry: false } },
    })
    const accepted: SessionMutationStateResponse = {
      status: 'accepted',
      session: buildSessionSummary(),
      transcript: buildTranscriptSummary(),
    }
    const postSpy = vi.spyOn(api, 'post')
      .mockRejectedValueOnce(new TypeError('question response connection closed'))
      .mockResolvedValueOnce(mutationWire(accepted))
      .mockRejectedValueOnce(new TypeError('approval response connection closed'))
      .mockResolvedValueOnce(mutationWire(accepted))
    const wrapper = ({ children }: { children: ReactNode }) => (
      <QueryClientProvider client={queryClient}>{children}</QueryClientProvider>
    )
    const { result } = renderHook(() => ({
      question: useRespondToSessionUserInputRequest(),
      approval: useRespondToSessionPermissionRequest(),
    }), { wrapper })

    await result.current.question.mutateAsync({
      labId: 'lab-1',
      sessionId: '55555555-5555-5555-5555-555555555555',
      transcriptId: 'transcript-1',
      requestId: 'question-1',
      idempotencyKey: 'question-response-1',
      answers: { choice: 'alpha' },
    })
    await result.current.approval.mutateAsync({
      labId: 'lab-1',
      sessionId: '55555555-5555-5555-5555-555555555555',
      transcriptId: 'transcript-1',
      requestId: 'permission-1',
      idempotencyKey: 'approval-response-1',
      approved: true,
    })

    expect(postSpy).toHaveBeenCalledTimes(4)
    expect(postSpy.mock.calls[1]).toEqual(postSpy.mock.calls[0])
    expect(postSpy.mock.calls[3]).toEqual(postSpy.mock.calls[2])
  })

  it.each(['question', 'approval'] as const)(
    'refreshes the Agent when an uncertain %s response has a rejected replay', async (operation) => {
      const queryClient = new QueryClient({
        defaultOptions: { mutations: { retry: false } },
      })
      const firstError = new TypeError('response connection closed')
      const postSpy = vi.spyOn(api, 'post')
        .mockRejectedValueOnce(firstError)
        .mockRejectedValueOnce(rateLimitedError())
      const invalidateSpy = vi.spyOn(queryClient, 'invalidateQueries')
      const wrapper = ({ children }: { children: ReactNode }) => (
        <QueryClientProvider client={queryClient}>{children}</QueryClientProvider>
      )
      const { result } = renderHook(() => ({
        question: useRespondToSessionUserInputRequest(),
        approval: useRespondToSessionPermissionRequest(),
      }), { wrapper })
      const identity = {
        labId: 'lab-1',
        sessionId: '55555555-5555-5555-5555-555555555555',
        transcriptId: 'transcript-1',
        requestId: 'request-1',
        idempotencyKey: 'response-1',
      }
      const response = operation === 'question'
        ? result.current.question.mutateAsync({ ...identity, answers: { choice: 'alpha' } })
        : result.current.approval.mutateAsync({ ...identity, approved: true })

      await expect(response).rejects.toBe(firstError)

      expect(postSpy).toHaveBeenCalledTimes(2)
      expect(postSpy.mock.calls[1]).toEqual(postSpy.mock.calls[0])
      expect(invalidateSpy).toHaveBeenCalledWith({
        queryKey: sessionKeys.sessions(identity.labId),
        exact: true,
      })
      expect(invalidateSpy).toHaveBeenCalledWith({
        queryKey: sessionKeys.entriesInfiniteRoot(
          identity.labId, identity.sessionId, identity.transcriptId,
        ),
        exact: false,
        refetchType: 'active',
      }, { throwOnError: true })
    },
  )
})
