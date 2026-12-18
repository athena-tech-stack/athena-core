import { fromJson } from '@bufbuild/protobuf'
import { AgentSummarySchema } from '@/api/generated/proto/athena/session/v1/stream_pb'
import { agentSummary } from '@/api/sessionAdapter'
import { agentWire } from '@/test/sessionContracts'
import { createSelectionOrder } from '@/pages/lab/selectionOrder'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { act, fireEvent, render, screen, waitFor, within } from '@testing-library/react'
import { useState } from 'react'
import userEvent from '@testing-library/user-event'
import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { Link, MemoryRouter, useSearchParams } from 'react-router-dom'

import SessionPanel from '../SessionPanel'
import { isClosedTranscriptConflict } from '../sessionPanelProjections'
import type { SessionPanelProps } from '../sessionPanelTypes'
import { useSessionStream } from '../useSessionStream'
import { GrpcWebError } from '@/api/grpcWeb'
import { ApiError } from '@/api/client'
import { sessionKeys } from '@/api/sessionKeys'
import { notesApi } from '@/api/notes'
import { useLabPageSurfaceState } from '@/hooks/useLabPageSurfaceState'
import { useSessionSelection } from '@/hooks/useSessionSelection'
import type { SessionMessageReceipt } from '@/api/sessionTranscriptRequests'
import type {
  LabModelRoute,
  RunNodeSessions,
  SessionEntry,
  SessionMutationStateResponse,
  SessionQueueSummary,
  SessionSummary,
  SessionTranscriptSummary,
  Workspace,
} from '@/types'

let selectionOrder = createSelectionOrder()
const mockCreateSession = vi.fn()
const mockCreateSessionTranscript = vi.fn()
const mockCloseSessionTranscript = vi.fn()
const mockResumeSessionTranscript = vi.fn()
const mockClearSession = vi.fn()
const mockPatchSessionTranscriptModel = vi.fn()
const mockRenameSessionTranscript = vi.fn()
const mockSetSessionTranscriptApprovalMode = vi.fn()
const mockSetSessionTranscriptMemoryNamespaces = vi.fn()
const mockPostSessionMessage = vi.fn()
const mockRespondToSessionPermissionRequest = vi.fn()
const mockRespondToSessionUserInputRequest = vi.fn()
const mockStopSessionTranscript = vi.fn()
const mockArmSessionRunNavigation = vi.fn()
const mockRefetchSessionTranscripts = vi.fn()
const mockRefetchSessionEntries = vi.fn()
const mockRefetchSessionModels = vi.fn()
const mockRefetchSessions = vi.fn()
const mockRefetchExactSession = vi.fn()
const mockRefetchExactTranscript = vi.fn()
const mockRefetchTeams = vi.fn()
const mockSelectTeam = vi.fn()
const mockNavigate = vi.fn()
const mockClipboardWriteText = vi.fn()
let mockPostSessionMessagePending = false
let mockCreateSessionTranscriptPending = false
let mockSessionTranscriptsLoading = false
let mockSessionTranscriptsError = false
let mockSessionTranscriptsDataAvailable = true
let mockSessionModelsLoading = false
let mockSessionModelsError = false
let mockSessionModelsDataAvailable = true
let mockSessionModelsRefetching = false
let mockSessionModelsUpdatedAt = 1
let mockEffectiveDefaultRouteId: string | null | undefined
let mockExactSessionLoading = false
let mockExactSessionError: Error | null = null
let mockExactTranscriptLoading = false
let mockExactTranscriptError = false
let mockRunNodeSessionsData: RunNodeSessions | undefined
let mockRunNodeSessionsLoading = false
let mockSessionEntriesLoading = false
let mockSessionEntriesError = false
let mockSessionsLoading = false
let mockSessionsError = false
let mockSessionsDataAvailable = true
let mockTeamsDataAvailable = true
let mockTeamsLoading = false
let mockTeamsError = false
let mockTeamsRefetching = false
let mockRespondToSessionPermissionPending = false
let mockRespondToSessionUserInputPending = false

function closedAgentError(message = 'This wording may change'): ApiError {
  return new ApiError(409, 'Conflict', {
    failure: {
      kind: 'failed_precondition',
      code: 'AGENT_CLOSED',
      message,
      retryable: false,
      certainty: 'known',
    },
  })
}

function modelChangeError(message: string): ApiError {
  return new ApiError(409, 'Conflict', {
    failure: {
      kind: 'failed_precondition',
      code: 'agent_busy',
      message,
      retryable: false,
      certainty: 'known',
    },
  })
}

function unavailableApiError(message: string): ApiError {
  return new ApiError(503, 'Service Unavailable', {
    failure: {
      kind: 'unavailable',
      code: 'service_unavailable',
      message,
      retryable: true,
      certainty: 'known',
    },
  })
}

function ambiguousApiError(message: string): ApiError {
  return new ApiError(500, 'Internal Server Error', {
    failure: {
      kind: 'internal',
      code: 'command_outcome_ambiguous',
      message,
      retryable: false,
      certainty: 'unknown',
    },
  })
}

const baseSession: SessionSummary = {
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

const peerSession: SessionSummary = {
  ...baseSession,
  id: 'peer-session',
  title: 'Peer session',
  open_transcript_id: 'peer-transcript-1',
}

const baseTranscript: SessionTranscriptSummary = {
  id: 'transcript-1',
  session_id: 'session-1',
  ordinal: 1,
  display_name: 'Agent 1',
  starter_preview: 'Empty agent',
  is_open: true,
  status: 'idle',
  pending_directive_count: 0,
  model_route_id: 'route-claude-3.7',
  approval_mode: 'skip',
  active_runtime: null,
  created_at: '2026-03-11T00:00:00Z',
  ended_at: null,
}

const peerTranscript: SessionTranscriptSummary = {
  ...baseTranscript,
  id: 'peer-transcript-1',
  session_id: 'peer-session',
}

let mockSessions: SessionSummary[] = [baseSession]
let mockExactSessionsById: Record<string, SessionSummary | null> = {}
let mockTranscriptsBySessionId: Record<string, SessionTranscriptSummary[]> = {
  'session-1': [baseTranscript],
}
let mockExactTranscriptsById: Record<string, SessionTranscriptSummary> = {}
let mockSessionModels: LabModelRoute[] = [
  {
    id: 'route-claude-3.7',
    model: { id: 'claude-3.7', name: 'claude-3.7', label: 'Claude 3.7', description: null },
    connection: { id: 'connection-anthropic', name: 'Athena Anthropic', scope: 'installation' },
    display_label: 'Claude 3.7',
    selectable: true,
    unavailable_reason: null,
  },
  {
    id: 'route-gpt-5',
    model: { id: 'gpt-5', name: 'gpt-5', label: 'GPT-5', description: null },
    connection: { id: 'connection-openai', name: 'Athena OpenAI', scope: 'installation' },
    display_label: 'GPT-5',
    selectable: true,
    unavailable_reason: null,
  },
]
let mockLabTeamId = 'team-1'
let mockCurrentTeamRole = 'admin'
let mockCurrentTeamCanManageModelConnections = true
let mockSelectedTeamId = 'team-1'
let mockOtherTeams: Array<{
  id: string
  is_selected: boolean
  role: 'admin' | 'member'
  capabilities: { can_manage_model_connections: boolean }
}> = []
let mockEntries: SessionEntry[] = []
let mockEntryPages: SessionEntry[][] | null = null
let mockLiveEntries: SessionEntry[] = []
let mockSessionQueue: SessionQueueSummary = {
  pending_count: 0,
  manual_pending_count: 0,
  auto_pending_count: 0,
  groups: [],
}

const connectedWorkspaces: Workspace[] = [
  {
    id: 'workspace-1',
    lab_id: 'lab-1',
    name: 'Athena Repo',
    repo_url: 'https://github.com/test/athena',
    last_seen_at: '2026-03-13T00:00:00Z',
    last_commit_sha: 'abcdef1234567890', // pragma: allowlist secret
    is_dirty: false,
    current_branch: 'main',
    status: 'connected',
    connected_daemon_count: 1,
    connected_daemons: [
      {
        compute_endpoint_id: 'endpoint-1',
        compute_pool_id: 'pool-1',
        connection_generation: 1,
        name: 'Session daemon',
        machine_id: 'machine-1',
        local_path: '/tmp/athena',
        current_branch: 'main',
        is_selected_surface: true,
        is_preferred_host: true,
        is_active_host: true,
      },
    ],
    readiness: {
      has_active_host: true,
      status_label: 'Connected',
    },
    created_at: '2026-03-13T00:00:00Z',
  },
]

vi.mock('react-router-dom', async () => {
  const actual = await vi.importActual<typeof import('react-router-dom')>('react-router-dom')
  return {
    ...actual,
    useNavigate: () => mockNavigate,
  }
})

vi.mock('@/api/hooks', () => ({
  useSessions: () => ({
    data: mockSessionsDataAvailable ? mockSessions : undefined,
    isLoading: mockSessionsLoading,
    error: mockSessionsError ? new Error('sessions unavailable') : null,
    refetch: mockRefetchSessions,
  }),
  useSession: (_labId: string, sessionId: string | null) => ({
    data: sessionId ? mockExactSessionsById[sessionId] : undefined,
    isLoading: mockExactSessionLoading,
    error: mockExactSessionError,
    refetch: mockRefetchExactSession,
  }),
  useLab: () => ({ data: { team_id: mockLabTeamId } }),
  useCurrentUser: () => ({ data: { selected_team_id: mockSelectedTeamId } }),
  useLabModelRoutes: () => ({
    data: mockSessionModelsDataAvailable
      ? {
          routes: mockSessionModels,
          default_route_id: mockSessionModels[0]?.id ?? null,
          effective_default_route_id: mockEffectiveDefaultRouteId === undefined
            ? mockSessionModels.find((route) => route.selectable)?.id ?? null
            : mockEffectiveDefaultRouteId,
        }
      : undefined,
    dataUpdatedAt: mockSessionModelsUpdatedAt,
    isLoading: mockSessionModelsLoading,
    isFetching: mockSessionModelsRefetching,
    error: mockSessionModelsError ? new Error('model routes unavailable') : null,
    refetch: mockRefetchSessionModels,
  }),
  useMyTeams: () => ({
    data: mockTeamsDataAvailable
      ? [
          {
            id: 'team-1',
            is_selected: true,
            role: mockCurrentTeamRole,
            capabilities: { can_manage_model_connections: mockCurrentTeamCanManageModelConnections },
          },
          ...mockOtherTeams,
        ]
      : undefined,
    isLoading: mockTeamsLoading,
    isFetching: mockTeamsRefetching,
    error: mockTeamsError ? new Error('teams unavailable') : null,
    refetch: mockRefetchTeams,
  }),
  useSelectTeam: () => ({ mutateAsync: mockSelectTeam, isPending: false }),
  useCreateSession: () => ({ mutateAsync: mockCreateSession, isPending: false }),
  useCreateSessionTranscript: () => ({
    mutateAsync: mockCreateSessionTranscript,
    isPending: mockCreateSessionTranscriptPending,
  }),
  useResumeSessionTranscript: () => ({ mutateAsync: mockResumeSessionTranscript, isPending: false }),
  useCloseSessionTranscript: () => ({ mutateAsync: mockCloseSessionTranscript, isPending: false }),
  useClearSession: () => ({ mutateAsync: mockClearSession, isPending: false }),
  usePatchSessionTranscriptModel: () => ({
    mutateAsync: mockPatchSessionTranscriptModel,
    isPending: false,
  }),
  useRenameSessionTranscript: () => ({
    mutateAsync: mockRenameSessionTranscript,
    isPending: false,
  }),
  useSetSessionTranscriptApprovalMode: () => ({
    mutateAsync: mockSetSessionTranscriptApprovalMode,
    isPending: false,
  }),
  useSetSessionTranscriptMemoryNamespaces: () => ({
    mutateAsync: mockSetSessionTranscriptMemoryNamespaces,
    isPending: false,
  }),
  useSessionTranscripts: (_labId: string, sessionId: string | null) => ({
    data: mockSessionTranscriptsDataAvailable
      ? (sessionId ? mockTranscriptsBySessionId[sessionId] ?? [] : [])
      : undefined,
    isLoading: mockSessionTranscriptsLoading,
    error: mockSessionTranscriptsError ? new Error('transcripts unavailable') : null,
    refetch: () => mockRefetchSessionTranscripts(sessionId),
  }),
  useSessionTranscript: (
    _labId: string,
    _sessionId: string | null,
    transcriptId: string | null,
  ) => ({
    data: transcriptId ? mockExactTranscriptsById[transcriptId] : undefined,
    isLoading: mockExactTranscriptLoading,
    error: mockExactTranscriptError ? new Error('exact transcript unavailable') : null,
    refetch: mockRefetchExactTranscript,
  }),
  useRunNodeSessions: () => ({
    data: mockRunNodeSessionsData,
    isLoading: mockRunNodeSessionsLoading,
  }),
  useSessionEntriesInfinite: () => ({
    data: mockSessionEntriesLoading ? undefined : {
      pages: (mockEntryPages ?? [mockEntries]).map((entries) => ({
        entries,
        nextPageToken: null,
        streamCursor: 'snapshot-cursor',
      })),
      pageParams: [undefined],
    },
    liveEntries: mockLiveEntries,
    streamCursor: mockSessionEntriesLoading ? null : 'snapshot-cursor',
    isError: mockSessionEntriesError,
    isLoading: mockSessionEntriesLoading,
    fetchNextPage: vi.fn(),
    hasNextPage: false,
    isFetchingNextPage: false,
    refetch: mockRefetchSessionEntries,
  }),
  useSessionQueue: () => ({ data: mockSessionQueue, isLoading: false }),
  usePostSessionMessage: () => ({ mutateAsync: mockPostSessionMessage, isPending: mockPostSessionMessagePending }),
  useRespondToSessionPermissionRequest: () => ({
    mutateAsync: mockRespondToSessionPermissionRequest,
    isPending: mockRespondToSessionPermissionPending,
  }),
  useRespondToSessionUserInputRequest: () => ({
    mutateAsync: mockRespondToSessionUserInputRequest,
    isPending: mockRespondToSessionUserInputPending,
  }),
  useStopSessionTranscript: () => ({ mutateAsync: mockStopSessionTranscript, isPending: false }),
}))

vi.mock('../useSessionStream', () => ({
  useSessionStream: vi.fn(),
}))

vi.mock('@/api/notes', async (importOriginal) => {
  const actual = await importOriginal<typeof import('@/api/notes')>()
  return {
    ...actual,
    notesApi: {
      ...actual.notesApi,
      namespaces: vi.fn().mockResolvedValue({ namespaces: [] }),
    },
  }
})

vi.mock('../useSessionSignals', () => ({
  maxSessionEntrySeq: (entries: SessionEntry[]) => (
    entries.reduce((maximum, entry) => Math.max(maximum, entry.seq), 0)
  ),
  useSessionSignals: vi.fn(() => ({
    armSessionRunNavigation: mockArmSessionRunNavigation,
  })),
}))

type PanelFixtureProps = Omit<SessionPanelProps, 'activeTranscriptId' | 'onActiveTranscriptChange'> & {
  initialTranscriptId?: string | null
  onActiveTranscriptChange?: SessionPanelProps['onActiveTranscriptChange']
}

function PanelFixture({ initialTranscriptId = null, onActiveTranscriptChange, ...props }: PanelFixtureProps) {
  const [activeTranscriptId, setActiveTranscriptId] = useState<string | null>(initialTranscriptId)
  return <SessionPanel
    {...props}
    activeTranscriptId={activeTranscriptId}
    onActiveTranscriptChange={(transcriptId) => {
      setActiveTranscriptId(transcriptId)
      onActiveTranscriptChange?.(transcriptId)
    }}
  />
}

function renderComponent({ activeTranscriptId, ...props }: Partial<SessionPanelProps> = {}) {
  const queryClient = new QueryClient({
    defaultOptions: { queries: { retry: false } },
  })
  const result = render(
    <QueryClientProvider client={queryClient}>
      <PanelFixture
        selectionOrder={selectionOrder}
        labId="lab-1"
        activeSessionId="session-1"
        labName="Athena"
        workspaces={connectedWorkspaces}
        workspacesLoading={false}
        initialTranscriptId={activeTranscriptId}
        {...props}
      />
    </QueryClientProvider>,
  )
  return { ...result, queryClient }
}

function deferred<T>() {
  let resolve!: (value: T | PromiseLike<T>) => void
  let reject!: (reason?: unknown) => void
  const promise = new Promise<T>((res, rej) => {
    resolve = res
    reject = rej
  })
  return { promise, resolve, reject }
}

function renderRoutedPanel() {
  function RoutedPanel() {
    const [params] = useSearchParams()
    const { session: requestedSession } = useSessionSelection('lab-1', params.get('sessionId'))
    const surface = useLabPageSurfaceState({
      labId: 'lab-1',
      sessions: mockSessions,
      requestedSession,
      sessionsLoading: false,
      showAgent: true,
      openAgentPanel: () => {},
      closeAgentPanel: () => {},
    })
    return <>
      <button onClick={() => surface.handleSelectSessionSurface('session-1')}>Original Session</button>
      <button onClick={() => surface.handleSelectSessionSurface('peer-session')}>Peer Session</button>
      <Link to="/app/labs/lab-1?sessionId=session-1&agentId=transcript-1">Original Agent link</Link>
      <Link to="/app/labs/lab-1?sessionId=session-1&agentId=transcript-2">Second Agent link</Link>
      <output data-testid="selected-route">{surface.sessionIdParam}:{surface.agentIdParam}</output>
      <SessionPanel
        labId="lab-1"
        labName="Athena"
        workspaces={connectedWorkspaces}
        selectionOrder={surface.selectionOrder}
        activeSessionId={surface.sessionIdParam}
        activeTranscriptId={surface.agentIdParam}
        onActiveTranscriptChange={surface.selectTranscript}
      />
    </>
  }
  return render(<QueryClientProvider client={new QueryClient({ defaultOptions: { queries: { retry: false } } })}>
    <MemoryRouter useTransitions={false} initialEntries={['/app/labs/lab-1?sessionId=session-1&agentId=transcript-1']}>
      <RoutedPanel />
    </MemoryRouter>
  </QueryClientProvider>)
}

function sessionEntry(overrides: Partial<SessionEntry>): SessionEntry {
  const payload = overrides.payload ?? { text: 'Committed text', stream_key: 'text:0' }
  const defaultDisplayText = typeof payload.text === 'string' ? payload.text : null
  const displayText = Object.prototype.hasOwnProperty.call(overrides, 'display_text')
    ? (overrides.display_text ?? null)
    : defaultDisplayText
  const output = Object.prototype.hasOwnProperty.call(overrides, 'output')
    ? (overrides.output ?? null)
    : displayText
      ? {
        type: 'text' as const,
        content: displayText,
        metadata: {
          entry_id: overrides.id ?? 'entry-1',
          seq: overrides.seq ?? 1,
          kind: overrides.kind ?? 'assistant_text',
          role: 'assistant',
          stream_id: typeof payload.stream_id === 'string'
            ? payload.stream_id
            : `directive-1:occurrence-1:${String(payload.stream_key ?? 'text:0')}`,
        },
      }
      : null
  return {
    id: 'entry-1',
    transcript_id: 'transcript-1',
    seq: 1,
    kind: 'assistant_text',
    directive_id: 'directive-1',
    source_event_id: null,
    payload,
    display_text: displayText,
    output,
    signals: [],
    created_at: '2026-03-11T00:00:01Z',
    ...overrides,
  }
}

function sessionMutationStateResponse(
  overrides: {
    status?: SessionMutationStateResponse['status']
    session?: Partial<SessionSummary>
    transcript?: Partial<SessionTranscriptSummary>
  } = {},
): SessionMutationStateResponse {
  const session = {
    ...baseSession,
    ...(overrides.session ?? {}),
  }
  const transcript = {
    ...baseTranscript,
    session_id: session.id,
    ...(overrides.transcript ?? {}),
  }
  return {
    status: overrides.status ?? 'queued',
    session,
    transcript,
  }
}

function sessionMessageReceipt(
  overrides: Partial<SessionMessageReceipt> = {},
): SessionMessageReceipt {
  return {
    id: 'directive-1',
    agent_id: 'transcript-1',
    accepted_at: '2026-03-11T00:00:01Z',
    ...overrides,
  }
}

describe('SessionPanel', () => {
  beforeEach(() => {
    selectionOrder = createSelectionOrder()
    mockClipboardWriteText.mockReset()
    mockClipboardWriteText.mockResolvedValue(undefined)
    Object.defineProperty(navigator, 'clipboard', {
      configurable: true,
      value: { writeText: mockClipboardWriteText },
    })
    mockSessions = [baseSession]
    mockExactSessionsById = {}
    mockTranscriptsBySessionId = {
      'session-1': [baseTranscript],
    }
    mockExactTranscriptsById = {}
    mockEntries = []
    mockEntryPages = null
    mockLiveEntries = []
    mockSessionModels = [
      {
        id: 'route-claude-3.7',
        model: { id: 'claude-3.7', name: 'claude-3.7', label: 'Claude 3.7', description: null },
        connection: { id: 'connection-anthropic', name: 'Athena Anthropic', scope: 'installation' },
        display_label: 'Claude 3.7',
        selectable: true,
        unavailable_reason: null,
      },
      {
        id: 'route-gpt-5',
        model: { id: 'gpt-5', name: 'gpt-5', label: 'GPT-5', description: null },
        connection: { id: 'connection-openai', name: 'Athena OpenAI', scope: 'installation' },
        display_label: 'GPT-5',
        selectable: true,
        unavailable_reason: null,
      },
    ]
    mockSessionModelsLoading = false
    mockSessionModelsError = false
    mockSessionModelsDataAvailable = true
    mockSessionModelsRefetching = false
    mockSessionModelsUpdatedAt = 1
    mockEffectiveDefaultRouteId = undefined
    mockLabTeamId = 'team-1'
    mockCurrentTeamRole = 'admin'
    mockCurrentTeamCanManageModelConnections = true
    mockSelectedTeamId = 'team-1'
    mockOtherTeams = []
    mockTeamsDataAvailable = true
    mockTeamsLoading = false
    mockTeamsError = false
    mockTeamsRefetching = false
    mockCreateSession.mockReset()
    mockRefetchSessions.mockReset()
    mockRefetchSessions.mockResolvedValue({})
    mockRefetchSessionModels.mockReset()
    mockRefetchSessionModels.mockResolvedValue({})
    mockRefetchTeams.mockReset()
    mockRefetchTeams.mockResolvedValue({})
    mockSelectTeam.mockReset()
    mockSelectTeam.mockResolvedValue({ selected_team_id: 'team-1' })
    mockNavigate.mockReset()
    mockCreateSessionTranscript.mockReset()
    mockResumeSessionTranscript.mockReset()
    mockCloseSessionTranscript.mockReset()
    mockCloseSessionTranscript.mockResolvedValue(sessionMutationStateResponse({
      status: 'closed',
      transcript: {
        ended_at: '2026-03-11T00:02:00Z',
        is_open: false,
      },
    }))
    mockSessionQueue = {
      pending_count: 0,
      manual_pending_count: 0,
      auto_pending_count: 0,
      groups: [],
    }
    mockClearSession.mockReset()
    mockClearSession.mockResolvedValue(sessionMutationStateResponse({
      status: 'cleared',
    }))
    mockPatchSessionTranscriptModel.mockReset()
    mockRenameSessionTranscript.mockReset()
    mockSetSessionTranscriptApprovalMode.mockReset()
    mockPostSessionMessage.mockReset()
    mockPostSessionMessagePending = false
    mockCreateSessionTranscriptPending = false
    mockSessionTranscriptsLoading = false
    mockSessionTranscriptsError = false
    mockSessionTranscriptsDataAvailable = true
    mockExactSessionLoading = false
    mockExactSessionError = null
    mockExactTranscriptLoading = false
    mockExactTranscriptError = false
    mockRunNodeSessionsData = undefined
    mockRunNodeSessionsLoading = false
    mockSessionEntriesLoading = false
    mockSessionEntriesError = false
    mockSessionsLoading = false
    mockSessionsError = false
    mockSessionsDataAvailable = true
    mockRefetchSessionTranscripts.mockReset()
    mockRefetchSessionTranscripts.mockImplementation(async (sessionId: string | null) => ({
      data: sessionId ? mockTranscriptsBySessionId[sessionId] ?? [] : [],
    }))
    mockRefetchExactSession.mockReset()
    mockRefetchExactSession.mockResolvedValue({})
    mockRefetchExactTranscript.mockReset()
    mockRefetchExactTranscript.mockResolvedValue({})
    mockRefetchSessionEntries.mockReset()
    mockRespondToSessionPermissionRequest.mockReset()
    mockRespondToSessionPermissionPending = false
    mockRespondToSessionUserInputRequest.mockReset()
    mockRespondToSessionUserInputPending = false
    mockStopSessionTranscript.mockReset()
    mockArmSessionRunNavigation.mockReset()
  })

  afterEach(() => {
    vi.clearAllMocks()
  })

  it('renders the active session and composer', async () => {
    renderComponent()

    expect(screen.getByRole('button', { name: 'Agent 1' })).toBeInTheDocument()
    expect(screen.getByPlaceholderText('Message session...')).toBeInTheDocument()
    expect(screen.getByRole('button', { name: 'New agent' })).toBeInTheDocument()
    expect(screen.getByText('skip')).toBeInTheDocument()
  })

  it.each([
    [{ effort: 'high' }, [{ effort: 'high' }], 'Opus 5 · high · Athena Anthropic'],
    [{ effort: 'low' }, [{ effort: 'high' }, { effort: 'low' }], 'Opus 5 · low · Athena Anthropic'],
    [{ budget_tokens: 4096 }, [{ budget_tokens: 4096 }], 'Opus 5 · 4096 tokens · Athena Anthropic'],
    [undefined, [{ effort: 'high' }, { effort: 'low' }], 'Opus 5 · high · Athena Anthropic'],
    [undefined, [{ budget_tokens: 4096 }], 'Opus 5 · 4096 tokens · Athena Anthropic'],
    [undefined, [], 'Opus 5 · Athena Anthropic'],
  ] as const)('renders the model, thinking and connection in order (%s)', (thinking, options, label) => {
    mockTranscriptsBySessionId[baseSession.id] = [{ ...baseTranscript, thinking }]
    mockSessionModels[0] = {
      ...mockSessionModels[0],
      model: { ...mockSessionModels[0].model, label: 'Opus 5' },
      display_label: 'Opus 5 · Athena Anthropic',
      thinking_options: [...options],
    }
    renderComponent()

    expect(screen.getByText(label)).toBeInTheDocument()
  })

  it('does not project a failed session read as an empty lab', async () => {
    const user = userEvent.setup()
    mockSessionsDataAvailable = false
    mockSessionsError = true

    renderComponent({ activeSessionId: null })

    expect(screen.getByText('Sessions unavailable')).toBeInTheDocument()
    expect(screen.queryByText('No session selected')).not.toBeInTheDocument()
    await user.click(screen.getByRole('button', { name: 'Retry' }))
    expect(mockRefetchSessions).toHaveBeenCalledOnce()
  })

  it('keeps a cached session usable when its background refresh fails', () => {
    mockSessionsError = true

    renderComponent()

    expect(screen.getByRole('button', { name: 'Agent 1' })).toBeInTheDocument()
    expect(screen.getByPlaceholderText('Message session...')).toBeInTheDocument()
    expect(screen.queryByText('Sessions unavailable')).not.toBeInTheDocument()
  })

  it('does not project a failed exact Session read as no sessions', async () => {
    const user = userEvent.setup()
    mockExactSessionError = new Error('exact session unavailable')

    renderComponent({ activeSessionId: 'unlisted-session' })

    expect(screen.getByText('Sessions unavailable')).toBeInTheDocument()
    expect(screen.queryByText('No session selected')).not.toBeInTheDocument()
    await user.click(screen.getByRole('button', { name: 'Retry' }))
    expect(mockRefetchExactSession).toHaveBeenCalledOnce()
    expect(mockRefetchSessions).not.toHaveBeenCalled()
  })

  it('leaves agent unselected for an archived session link even when other sessions exist', async () => {
    const user = userEvent.setup()
    const onRequestCreateSession = vi.fn()
    mockExactSessionsById['archived-session'] = null

    renderComponent({ activeSessionId: 'archived-session', onRequestCreateSession })

    expect(screen.getByText('No session selected')).toBeInTheDocument()
    expect(screen.getByText('Select a session from Home or create one to start a private agent.')).toBeInTheDocument()
    expect(screen.queryByText('Sessions unavailable')).not.toBeInTheDocument()
    expect(screen.queryByPlaceholderText('Message session...')).not.toBeInTheDocument()
    await user.click(screen.getByRole('button', { name: 'New session' }))
    expect(onRequestCreateSession).toHaveBeenCalledOnce()
    expect(mockCreateSessionTranscript).not.toHaveBeenCalled()
  })

  it('keeps an exact Session usable when its collection read fails', () => {
    const unlistedSession = { ...baseSession, id: 'unlisted-session', open_transcript_id: null }
    mockSessionsDataAvailable = false
    mockSessionsError = true
    mockExactSessionsById[unlistedSession.id] = unlistedSession

    renderComponent({ activeSessionId: unlistedSession.id })

    expect(screen.getByText('No active agents')).toBeInTheDocument()
    expect(screen.queryByText('Sessions unavailable')).not.toBeInTheDocument()
    expect(screen.queryByText('No session selected')).not.toBeInTheDocument()
  })

  it('does not project a failed transcript list as no active agents', async () => {
    const user = userEvent.setup()
    mockSessionTranscriptsDataAvailable = false
    mockSessionTranscriptsError = true

    renderComponent({ activeSessionId: 'session-1' })

    expect(screen.getByText('Agents unavailable')).toBeInTheDocument()
    expect(screen.queryByText('No active agents')).not.toBeInTheDocument()
    expect(screen.getByRole('button', { name: 'New agent' })).toBeDisabled()
    await user.click(screen.getByRole('button', { name: 'Retry' }))
    expect(mockRefetchSessionTranscripts).toHaveBeenCalledOnce()
  })

  it('keeps cached agents and their selection when the transcript refresh fails', () => {
    mockSessionTranscriptsError = true

    renderComponent({ activeSessionId: 'session-1' })

    expect(screen.getByRole('button', { name: 'Agent 1' })).toHaveAttribute('aria-current', 'page')
    expect(screen.getByPlaceholderText('Message session...')).toBeInTheDocument()
    expect(screen.queryByText('Agents unavailable')).not.toBeInTheDocument()
  })

  it('does not project a failed exact Agent read as empty history', async () => {
    const user = userEvent.setup()
    mockExactTranscriptError = true

    renderComponent({
      activeSessionId: 'session-1',
      activeTranscriptId: 'unlisted-agent',
    })

    expect(screen.getByText('Agents unavailable')).toBeInTheDocument()
    expect(screen.queryByText('No active agents')).not.toBeInTheDocument()
    expect(screen.queryByText('What would you like to cook?')).not.toBeInTheDocument()
    await user.click(screen.getByRole('button', { name: 'Retry' }))
    expect(mockRefetchExactTranscript).toHaveBeenCalledOnce()
    expect(mockRefetchSessionTranscripts).not.toHaveBeenCalled()
  })

  it('keeps an exact Agent usable when its collection read fails', () => {
    const exactTranscript = { ...baseTranscript, id: 'unlisted-agent', display_name: 'Exact agent' }
    mockSessionTranscriptsDataAvailable = false
    mockSessionTranscriptsError = true
    mockExactTranscriptsById[exactTranscript.id] = exactTranscript

    renderComponent({
      activeSessionId: 'session-1',
      activeTranscriptId: exactTranscript.id,
    })

    expect(screen.getByRole('button', { name: 'Exact agent' })).toHaveAttribute('aria-current', 'page')
    expect(screen.queryByText('Agents unavailable')).not.toBeInTheDocument()
  })

  it('does not present a hydrating transcript as an empty agent', () => {
    mockSessionEntriesLoading = true

    renderComponent()

    expect(screen.getByRole('status', { name: 'Loading agent messages' })).toBeInTheDocument()
    expect(screen.queryByText('What would you like to cook?')).not.toBeInTheDocument()
  })

  it('distinguishes a transcript load failure from an empty agent and retries it', async () => {
    const user = userEvent.setup()
    mockSessionEntriesError = true

    renderComponent()

    expect(screen.getByText('Could not load messages.')).toBeInTheDocument()
    expect(screen.queryByText('What would you like to cook?')).not.toBeInTheDocument()
    await user.click(screen.getByRole('button', { name: 'Retry' }))
    expect(mockRefetchSessionEntries).toHaveBeenCalledOnce()
  })

  it('allows the owner to create the first agent when the session has no transcripts', async () => {
    const user = userEvent.setup()
    mockSessions = [{ ...baseSession, open_transcript_id: null }]
    mockTranscriptsBySessionId = { 'session-1': [] }
    mockCreateSessionTranscript.mockResolvedValue(baseTranscript)

    renderComponent()

    expect(screen.getByText('No active agents')).toBeInTheDocument()
    expect(screen.getByText('Start a new agent with this session.')).toBeInTheDocument()
    expect(screen.queryByText('What would you like to cook?')).not.toBeInTheDocument()
    expect(screen.queryByPlaceholderText('Message session...')).not.toBeInTheDocument()
    expect(screen.getByRole('button', { name: 'New agent' })).not.toBeDisabled()
    const newAgent = screen.getByRole('button', { name: 'Start new agent' })
    expect(newAgent).toHaveTextContent('New agent')
    expect(newAgent).not.toBeDisabled()

    await user.click(newAgent)

    expect(mockCreateSessionTranscript).toHaveBeenCalledWith({
      labId: 'lab-1',
      sessionId: 'session-1',
      idempotencyKey: expect.any(String),
    })
  })

  it('waits for agent-model readiness before allowing the first agent', () => {
    mockSessions = [{ ...baseSession, open_transcript_id: null }]
    mockTranscriptsBySessionId = { 'session-1': [] }
    mockSessionModelsLoading = true

    renderComponent()

    expect(screen.getByRole('status', { name: 'Loading agent models' })).toBeInTheDocument()
    expect(screen.queryByText('Checking agent models…')).not.toBeInTheDocument()
    expect(screen.getByRole('button', { name: 'New agent' })).toBeDisabled()
    expect(mockCreateSessionTranscript).not.toHaveBeenCalled()
  })

  it('uses the server-projected effective default instead of reconstructing Agent readiness', () => {
    mockSessions = [{ ...baseSession, open_transcript_id: null }]
    mockTranscriptsBySessionId = { 'session-1': [] }
    mockEffectiveDefaultRouteId = null

    renderComponent()

    expect(screen.getByText('Agent models unavailable')).toBeInTheDocument()
    expect(screen.getByRole('button', { name: 'New agent' })).toBeDisabled()
    expect(mockSessionModels.some((route) => route.selectable)).toBe(true)
    expect(mockCreateSessionTranscript).not.toHaveBeenCalled()
  })

  it('retries a failed agent-model readiness check', async () => {
    const user = userEvent.setup()
    mockSessions = [{ ...baseSession, open_transcript_id: null }]
    mockTranscriptsBySessionId = { 'session-1': [] }
    mockSessionModelsError = true
    mockSessionModelsDataAvailable = false

    renderComponent()

    expect(screen.getByText('Could not load agent models')).toBeInTheDocument()
    expect(screen.getByRole('button', { name: 'New agent' })).toBeDisabled()
    await user.click(screen.getByRole('button', { name: 'Retry' }))
    expect(mockRefetchSessionModels).toHaveBeenCalledOnce()
  })

  it('keeps cached agent-model routes usable when their background refresh fails', () => {
    mockSessions = [{ ...baseSession, open_transcript_id: null }]
    mockTranscriptsBySessionId = { 'session-1': [] }
    mockSessionModelsError = true

    renderComponent()

    expect(screen.queryByText('Could not load agent models')).not.toBeInTheDocument()
    expect(screen.getByText('No active agents')).toBeInTheDocument()
    expect(screen.getByRole('button', { name: 'New agent' })).not.toBeDisabled()
  })

  it('does not classify an active agent model from a failed first route read', () => {
    mockSessionModelsError = true
    mockSessionModelsDataAvailable = false

    renderComponent()

    expect(screen.queryByText('Unavailable model')).not.toBeInTheDocument()
    expect(screen.queryByTestId('agent-model-unavailable')).not.toBeInTheDocument()
    expect(screen.getByPlaceholderText('Message session...')).not.toBeDisabled()
  })

  it('guides an admin to model settings when no routes are configured', async () => {
    const user = userEvent.setup()
    mockSessions = [{ ...baseSession, open_transcript_id: null }]
    mockTranscriptsBySessionId = { 'session-1': [] }
    mockSessionModels = []

    renderComponent()

    expect(screen.getByText('No agent models configured')).toBeInTheDocument()
    await user.click(screen.getByRole('button', { name: 'Model settings' }))
    expect(mockSelectTeam).not.toHaveBeenCalled()
    expect(mockNavigate).toHaveBeenCalledWith('/app/settings?tab=developer')
    expect(screen.getByRole('button', { name: 'New agent' })).toBeDisabled()
    await user.click(screen.getByRole('button', { name: 'Check again' }))
    expect(mockRefetchSessionModels).toHaveBeenCalledOnce()
  })

  it('does not infer model-settings capability before teams load', () => {
    mockSessions = [{ ...baseSession, open_transcript_id: null }]
    mockTranscriptsBySessionId = { 'session-1': [] }
    mockSessionModels = []
    mockTeamsDataAvailable = false
    mockTeamsLoading = true

    renderComponent()

    expect(screen.getByText('No agent models configured')).toBeInTheDocument()
    expect(screen.getByRole('status', { name: 'Checking model settings access' })).toBeInTheDocument()
    expect(screen.queryByText(/Ask a team admin/)).not.toBeInTheDocument()
    expect(screen.queryByRole('button', { name: 'Model settings' })).not.toBeInTheDocument()
  })

  it('retries model-settings access without fabricating member guidance', async () => {
    const user = userEvent.setup()
    mockSessions = [{ ...baseSession, open_transcript_id: null }]
    mockTranscriptsBySessionId = { 'session-1': [] }
    mockSessionModels = []
    mockTeamsDataAvailable = false
    mockTeamsError = true

    renderComponent()

    expect(screen.getByText('Retry to check who can configure a model connection.')).toBeInTheDocument()
    expect(screen.queryByText(/Ask a team admin/)).not.toBeInTheDocument()
    await user.click(screen.getByRole('button', { name: 'Retry model settings access' }))
    expect(mockRefetchTeams).toHaveBeenCalledOnce()
  })

  it('keeps cached team capability authoritative through a background failure', () => {
    mockSessions = [{ ...baseSession, open_transcript_id: null }]
    mockTranscriptsBySessionId = { 'session-1': [] }
    mockSessionModels = []
    mockTeamsError = true

    renderComponent()

    expect(screen.getByText('Add a model connection in Settings before starting an agent.'))
      .toBeInTheDocument()
    expect(screen.getByRole('button', { name: 'Model settings' })).toBeInTheDocument()
    expect(screen.queryByRole('button', { name: 'Retry model settings access' }))
      .not.toBeInTheDocument()
  })

  it('does not grant model remediation from an admin role on another selected team', () => {
    mockSessions = [{ ...baseSession, open_transcript_id: null }]
    mockTranscriptsBySessionId = { 'session-1': [] }
    mockSessionModels = []
    mockLabTeamId = 'lab-team'
    mockCurrentTeamRole = 'admin'
    mockOtherTeams = [{
      id: 'lab-team',
      is_selected: false,
      role: 'member',
      capabilities: { can_manage_model_connections: false },
    }]

    renderComponent()

    expect(screen.getByText('Ask a team admin to configure a model connection.')).toBeInTheDocument()
    expect(screen.queryByRole('button', { name: 'Model settings' })).not.toBeInTheDocument()
  })

  it('selects the lab team before opening its model settings', async () => {
    const user = userEvent.setup()
    const selection = deferred<{ selected_team_id: string }>()
    mockSessions = [{ ...baseSession, open_transcript_id: null }]
    mockTranscriptsBySessionId = { 'session-1': [] }
    mockSessionModels = []
    mockLabTeamId = 'lab-team'
    mockCurrentTeamRole = 'member'
    mockCurrentTeamCanManageModelConnections = false
    mockOtherTeams = [{
      id: 'lab-team',
      is_selected: false,
      role: 'admin',
      capabilities: { can_manage_model_connections: true },
    }]
    mockSelectTeam.mockImplementation(() => selection.promise)

    renderComponent()

    await user.click(screen.getByRole('button', { name: 'Model settings' }))
    expect(mockSelectTeam).toHaveBeenCalledWith('lab-team')
    expect(mockNavigate).not.toHaveBeenCalled()

    await act(async () => {
      selection.resolve({ selected_team_id: 'lab-team' })
    })
    await waitFor(() => {
      expect(mockNavigate).toHaveBeenCalledWith('/app/settings?tab=developer')
    })
  })

  it('does not open Model settings when selecting the lab team fails', async () => {
    const user = userEvent.setup()
    mockSessions = [{ ...baseSession, open_transcript_id: null }]
    mockTranscriptsBySessionId = { 'session-1': [] }
    mockSessionModels = []
    mockLabTeamId = 'lab-team'
    mockOtherTeams = [{
      id: 'lab-team',
      is_selected: false,
      role: 'admin',
      capabilities: { can_manage_model_connections: true },
    }]
    mockSelectTeam.mockRejectedValue(unavailableApiError('Could not open Model settings.'))

    renderComponent()

    await user.click(screen.getByRole('button', { name: 'Model settings' }))

    expect(mockNavigate).not.toHaveBeenCalled()
    expect(await screen.findByRole('alert')).toHaveTextContent('Could not open Model settings.')
  })

  it('shows a canonical unavailable reason and team-admin guidance to a member', () => {
    mockSessions = [{ ...baseSession, open_transcript_id: null }]
    mockTranscriptsBySessionId = { 'session-1': [] }
    mockCurrentTeamRole = 'member'
    mockCurrentTeamCanManageModelConnections = false
    mockSessionModels = [{
      ...mockSessionModels[0],
      selectable: false,
      unavailable_reason: {
        code: 'credential_missing',
        short_label: 'Credential missing',
        detail: 'No credential is configured for Acme inference.',
        required_action: 'configure_connection',
      },
    }]

    renderComponent()

    expect(screen.getByText('Credential missing')).toBeInTheDocument()
    expect(screen.getByText(/No credential is configured for Acme inference/)).toBeInTheDocument()
    expect(screen.getByText(/Ask a team admin to configure a connection/)).toBeInTheDocument()
    expect(screen.queryByRole('button', { name: 'Model settings' })).not.toBeInTheDocument()
    expect(screen.getByRole('button', { name: 'New agent' })).toBeDisabled()
  })

  it('directs installation-scoped model failures to the installation administrator', () => {
    mockSessions = [{ ...baseSession, open_transcript_id: null }]
    mockTranscriptsBySessionId = { 'session-1': [] }
    mockSessionModels = [{
      ...mockSessionModels[0],
      connection: {
        ...mockSessionModels[0].connection,
        scope: 'installation',
      },
      selectable: false,
      unavailable_reason: {
        code: 'credential_missing',
        short_label: 'Credential missing',
        detail: 'No credential is configured for the installation connection.',
        required_action: 'contact_installation_admin',
      },
    }]

    renderComponent()

    expect(screen.getByText(/Contact the installation administrator/)).toBeInTheDocument()
    expect(screen.queryByRole('button', { name: 'Model settings' })).not.toBeInTheDocument()
    expect(screen.getByRole('button', { name: 'New agent' })).toBeDisabled()
  })

  it('waits for model readiness before consuming an initial directive', async () => {
    const serverDefaultTranscript: SessionTranscriptSummary = {
      ...baseTranscript,
      approval_mode: 'ask',
    }
    const onInitialDirectiveConsumed = vi.fn()
    mockSessions = [{ ...baseSession, open_transcript_id: null }]
    mockTranscriptsBySessionId = { 'session-1': [] }
    mockSessionModelsLoading = true
    mockCreateSessionTranscript.mockResolvedValue(serverDefaultTranscript)
    mockPostSessionMessage.mockResolvedValue(sessionMessageReceipt({
      agent_id: serverDefaultTranscript.id,
    }))
    const queryClient = new QueryClient({
      defaultOptions: { queries: { retry: false } },
    })
    const panel = () => (
      <QueryClientProvider client={queryClient}>
        <PanelFixture
          selectionOrder={selectionOrder}
          labId="lab-1"
          labName="Athena"
          workspaces={connectedWorkspaces}
          activeSessionId="session-1"
          initialDirective="Wait for a ready model"
          onInitialDirectiveConsumed={onInitialDirectiveConsumed}
        />
      </QueryClientProvider>
    )
    const { rerender } = render(panel())

    expect(screen.getByRole('status', { name: 'Loading agent models' })).toBeInTheDocument()
    expect(screen.queryByText('Checking agent models…')).not.toBeInTheDocument()
    expect(mockCreateSessionTranscript).not.toHaveBeenCalled()
    expect(mockPostSessionMessage).not.toHaveBeenCalled()
    expect(onInitialDirectiveConsumed).not.toHaveBeenCalled()

    mockSessionModelsLoading = false
    rerender(panel())

    await waitFor(() => {
      expect(mockCreateSessionTranscript).toHaveBeenCalledOnce()
      expect(mockPostSessionMessage).toHaveBeenCalledWith(expect.objectContaining({
        transcriptId: serverDefaultTranscript.id,
        content: 'Wait for a ready model',
      }))
      expect(onInitialDirectiveConsumed).toHaveBeenCalledOnce()
    })
  })

  it('retains a failed initial directive and safely retries it after model recovery', async () => {
    const serverDefaultTranscript: SessionTranscriptSummary = {
      ...baseTranscript,
      approval_mode: 'ask',
    }
    const onInitialDirectiveConsumed = vi.fn()
    mockSessions = [{ ...baseSession, open_transcript_id: null }]
    mockTranscriptsBySessionId = { 'session-1': [] }
    mockCreateSessionTranscript
      .mockRejectedValueOnce(unavailableApiError('Could not send message.'))
      .mockResolvedValueOnce(serverDefaultTranscript)
    mockPostSessionMessage.mockResolvedValue(sessionMessageReceipt({
      agent_id: serverDefaultTranscript.id,
    }))
    const queryClient = new QueryClient({
      defaultOptions: { queries: { retry: false } },
    })
    const panel = () => (
      <QueryClientProvider client={queryClient}>
        <PanelFixture
          selectionOrder={selectionOrder}
          labId="lab-1"
          labName="Athena"
          workspaces={connectedWorkspaces}
          activeSessionId="session-1"
          initialDirective="Retry after recovery"
          onInitialDirectiveConsumed={onInitialDirectiveConsumed}
        />
      </QueryClientProvider>
    )
    const { rerender } = render(panel())

    expect(await screen.findByRole('alert')).toHaveTextContent('Could not send message.')
    expect(mockCreateSessionTranscript).toHaveBeenCalledOnce()
    expect(mockPostSessionMessage).not.toHaveBeenCalled()
    expect(onInitialDirectiveConsumed).not.toHaveBeenCalled()

    // A successful refetch advances React Query's data timestamp even when
    // structural sharing preserves the exact route-array identity.
    mockSessionModelsUpdatedAt += 1
    rerender(panel())

    await waitFor(() => {
      expect(mockCreateSessionTranscript).toHaveBeenCalledTimes(2)
      expect(mockPostSessionMessage).toHaveBeenCalledWith(expect.objectContaining({
        transcriptId: serverDefaultTranscript.id,
        content: 'Retry after recovery',
      }))
      expect(onInitialDirectiveConsumed).toHaveBeenCalledOnce()
    })
    expect(mockCreateSessionTranscript.mock.calls[1][0].idempotencyKey).toBe(
      mockCreateSessionTranscript.mock.calls[0][0].idempotencyKey,
    )
  })

  it('preserves the server default when an initial directive creates the first Agent', async () => {
    const serverDefaultTranscript: SessionTranscriptSummary = {
      ...baseTranscript,
      approval_mode: 'ask',
    }
    const onInitialDirectiveConsumed = vi.fn()
    mockSessions = [{ ...baseSession, open_transcript_id: null }]
    mockTranscriptsBySessionId = { 'session-1': [] }
    mockCreateSessionTranscript.mockResolvedValue(serverDefaultTranscript)
    mockPostSessionMessage.mockResolvedValue(sessionMessageReceipt({
      agent_id: serverDefaultTranscript.id,
    }))

    renderComponent({
      activeSessionId: 'session-1',
      initialDirective: 'Start from the server default',
      onInitialDirectiveConsumed,
    })

    await waitFor(() => {
      expect(mockCreateSessionTranscript).toHaveBeenCalledWith({
        labId: 'lab-1',
        sessionId: 'session-1',
        idempotencyKey: expect.any(String),
      })
      expect(mockPostSessionMessage).toHaveBeenCalledWith(expect.objectContaining({
        transcriptId: serverDefaultTranscript.id,
        content: 'Start from the server default',
      }))
    })
    expect(mockSetSessionTranscriptApprovalMode).not.toHaveBeenCalled()
    expect(onInitialDirectiveConsumed).toHaveBeenCalledOnce()
  })

  it('posts session messages to the active session', async () => {
    const user = userEvent.setup()
    renderComponent()

    await user.type(screen.getByPlaceholderText('Message session...'), 'Inspect the repo{enter}')

    await waitFor(() => {
      expect(mockPostSessionMessage).toHaveBeenCalledWith(expect.objectContaining({
        labId: 'lab-1',
        sessionId: 'session-1',
        transcriptId: 'transcript-1',
        content: 'Inspect the repo',
        attachments: [],
      }))
    })
    expect(mockArmSessionRunNavigation).toHaveBeenCalledWith('session-1', 0)
  })

  it('presents an upstream outage as application feedback instead of a raw HTTP status', async () => {
    const user = userEvent.setup()
    mockPostSessionMessage.mockRejectedValue(unavailableApiError('Could not send message.'))
    renderComponent()

    await user.type(screen.getByPlaceholderText('Message session...'), 'Are you there?{enter}')

    const notice = await screen.findByRole('alert')
    expect(notice).toHaveTextContent('Could not send message.')
    expect(notice).not.toHaveTextContent('502 Bad Gateway')
    expect(notice).toHaveClass('w-fit', 'border-line', 'bg-bg-secondary/95')
  })

  it('keeps an optimistic message pending when the exact replay remains ambiguous', async () => {
    const user = userEvent.setup()
    mockPostSessionMessage.mockRejectedValue(
      ambiguousApiError('The message outcome is still unknown.'),
    )
    renderComponent()

    await user.type(screen.getByPlaceholderText('Message session...'), 'Keep this pending{enter}')

    await waitFor(() => {
      expect(mockPostSessionMessage).toHaveBeenCalledWith(expect.objectContaining({
        transcriptId: 'transcript-1',
        idempotencyKey: expect.any(String),
        content: 'Keep this pending',
      }))
    })
    expect(screen.getByText('Keep this pending')).toBeInTheDocument()
    expect(screen.getByPlaceholderText('Message session...')).toHaveValue('')
    expect(screen.queryByRole('alert')).not.toBeInTheDocument()
    expect(mockCreateSessionTranscript).not.toHaveBeenCalled()
  })

  it('classifies closed Agents only by the governed machine reason', () => {
    expect(isClosedTranscriptConflict(closedAgentError('arbitrary human wording'))).toBe(true)
    expect(isClosedTranscriptConflict(new ApiError(409, 'Conflict', {
      failure: {
        kind: 'failed_precondition',
        code: 'OTHER_CONFLICT',
        message: 'Session transcript is no longer open',
        retryable: false,
        certainty: 'known',
      },
    }))).toBe(false)
    expect(isClosedTranscriptConflict(new GrpcWebError(
      9,
      'arbitrary human wording',
      new Map(),
      [{
        kind: 'failure',
        failure: {
          kind: 'failed_precondition',
          code: 'AGENT_CLOSED',
          message: 'arbitrary human wording',
          retryable: false,
          certainty: 'known',
        },
      }],
    ))).toBe(true)
  })

  it('copies the failed source Agent when constructing a retry Agent', async () => {
    // Arming navigation shares the selection version with the route owner.
    mockArmSessionRunNavigation.mockImplementation(() => { selectionOrder.invalidate() })
    const user = userEvent.setup()
    const closedTranscriptConflict = closedAgentError()
    const retryTranscript = {
      ...baseTranscript,
      id: 'transcript-2',
      ordinal: 2,
      display_name: 'Agent 2',
    }
    mockCreateSessionTranscript.mockResolvedValue(retryTranscript)
    mockPostSessionMessage
      .mockRejectedValueOnce(closedTranscriptConflict)
      .mockResolvedValueOnce(sessionMessageReceipt({ agent_id: retryTranscript.id }))
    renderComponent()

    await user.type(screen.getByPlaceholderText('Message session...'), 'Retry this{enter}')

    await waitFor(() => {
      expect(mockCreateSessionTranscript).toHaveBeenCalledWith({
        labId: 'lab-1',
        sessionId: 'session-1',
        idempotencyKey: expect.any(String),
        modelRouteId: 'route-claude-3.7',
        approvalMode: baseTranscript.approval_mode,
      })
    })
    expect(mockPostSessionMessage).toHaveBeenLastCalledWith(expect.objectContaining({
      transcriptId: retryTranscript.id,
      content: 'Retry this',
    }))
    expect(mockArmSessionRunNavigation).toHaveBeenCalledTimes(2)
    expect(screen.getByRole('button', { name: 'Agent 2' })).toHaveAttribute('aria-current', 'page')
  })

  it('preserves a lab-only route and its thinking when retrying a closed Agent', async () => {
    const user = userEvent.setup()
    const source = { ...baseTranscript, model_route_id: 'private-route', thinking: { effort: 'high' } }
    mockTranscriptsBySessionId = { 'session-1': [source] }
    const next = { ...source, id: 'next-agent', ordinal: 2 }
    mockCreateSessionTranscript.mockResolvedValue(next)
    mockPostSessionMessage
      .mockRejectedValueOnce(closedAgentError())
      .mockResolvedValueOnce(sessionMessageReceipt({ agent_id: next.id }))
    renderComponent()

    expect(screen.queryByTestId('agent-model-unavailable')).not.toBeInTheDocument()
    await user.type(screen.getByPlaceholderText('Message session...'), 'Try again{enter}')
    await waitFor(() => expect(mockCreateSessionTranscript).toHaveBeenCalledWith({
      labId: 'lab-1',
      sessionId: 'session-1',
      idempotencyKey: expect.any(String),
      modelRouteId: source.model_route_id,
      thinking: source.thinking,
      approvalMode: source.approval_mode,
    }))
  })

  it('lets the server choose a ready route when retrying from an unavailable Agent model', async () => {
    const user = userEvent.setup()
    const closedTranscriptConflict = closedAgentError()
    const retryTranscript = {
      ...baseTranscript,
      id: 'transcript-2',
      ordinal: 2,
      model_route_id: 'route-gpt-5',
      display_name: 'Agent 2',
    }
    mockSessionModels = [
      { ...mockSessionModels[0], selectable: false },
      mockSessionModels[1],
    ]
    mockCreateSessionTranscript.mockResolvedValue(retryTranscript)
    mockPostSessionMessage
      .mockRejectedValueOnce(closedTranscriptConflict)
      .mockResolvedValueOnce(sessionMessageReceipt({ agent_id: retryTranscript.id }))
    renderComponent()

    await user.type(screen.getByPlaceholderText('Message session...'), 'Retry on a ready route{enter}')

    await waitFor(() => {
      expect(mockCreateSessionTranscript).toHaveBeenCalledWith({
        labId: 'lab-1',
        sessionId: 'session-1',
        idempotencyKey: expect.any(String),
        approvalMode: baseTranscript.approval_mode,
      })
    })
    expect(mockPostSessionMessage).toHaveBeenLastCalledWith(expect.objectContaining({
      transcriptId: retryTranscript.id,
      content: 'Retry on a ready route',
    }))
  })

  it('cleans up the pending message when retry Agent creation fails', async () => {
    const user = userEvent.setup()
    const closedTranscriptConflict = closedAgentError()
    const retryCreation = deferred<SessionTranscriptSummary>()
    mockPostSessionMessage.mockRejectedValueOnce(closedTranscriptConflict)
    mockCreateSessionTranscript.mockImplementation(() => retryCreation.promise)
    renderComponent()

    await user.type(screen.getByPlaceholderText('Message session...'), 'Retry cannot start{enter}')

    expect(await screen.findByText('Retry cannot start')).toBeInTheDocument()
    await act(async () => {
      retryCreation.reject(unavailableApiError('Could not send message.'))
    })

    expect(await screen.findByRole('alert')).toHaveTextContent('Could not send message.')
    await waitFor(() => {
      expect(screen.getAllByText('Retry cannot start')).toHaveLength(1)
      expect(screen.getByPlaceholderText('Message session...')).toHaveValue('Retry cannot start')
      expect(screen.getByText('What would you like to cook?')).toBeInTheDocument()
    })
  })

  it.each(['snapshot', 'stream'] as const)(
    'reconciles an ambiguously acknowledged message by operation identity from the %s',
    async (source) => {
    const user = userEvent.setup()
    mockPostSessionMessage.mockRejectedValue(
      ambiguousApiError('The message outcome is still unknown.'),
    )
    const view = renderComponent()
    await user.type(screen.getByPlaceholderText('Message session...'), 'Inspect the repo{enter}')
    await waitFor(() => expect(mockPostSessionMessage).toHaveBeenCalledOnce())
    const idempotencyKey = mockPostSessionMessage.mock.calls[0]?.[0].idempotencyKey
    expect(idempotencyKey).toEqual(expect.any(String))
    expect(screen.getAllByText('Inspect the repo')).toHaveLength(1)

    const durableEntry = sessionEntry({
      id: 'entry-user-1',
      seq: 1,
      kind: 'user_message',
      display_text: 'Inspect the repo',
      output: {
        type: 'text',
        content: 'Inspect the repo',
        metadata: {
          role: 'user',
          receipt_id: 'accepted-receipt',
          idempotency_key: idempotencyKey,
        },
      },
    })
    // Identical older text belongs to a different operation and must not
    // consume the pending occurrence.
    mockEntries = [{
      ...durableEntry,
      output: {
        ...durableEntry.output!,
        metadata: { role: 'user', idempotency_key: 'older-operation' },
      },
    }]
    view.rerender(<QueryClientProvider client={view.queryClient}><PanelFixture selectionOrder={selectionOrder} labId="lab-1" activeSessionId="session-1" labName="Athena" workspaces={connectedWorkspaces} workspacesLoading={false} /></QueryClientProvider>)
    expect(screen.getAllByText('Inspect the repo')).toHaveLength(2)
    if (source === 'snapshot') mockEntries = [durableEntry]
    else { mockEntries = []; mockLiveEntries = [durableEntry] }
    view.rerender(<QueryClientProvider client={view.queryClient}><PanelFixture selectionOrder={selectionOrder} labId="lab-1" activeSessionId="session-1" labName="Athena" workspaces={connectedWorkspaces} workspacesLoading={false} /></QueryClientProvider>)
    await waitFor(() => expect(screen.getAllByText('Inspect the repo')).toHaveLength(1))
    },
  )

  it('reconciles live delivery that arrives before the send acknowledgement', async () => {
    const user = userEvent.setup()
    const acknowledgement = deferred<SessionMessageReceipt>()
    mockPostSessionMessage.mockImplementation(() => acknowledgement.promise)
    const view = renderComponent()

    await user.type(screen.getByPlaceholderText('Message session...'), 'Delivered first{enter}')
    await waitFor(() => expect(mockPostSessionMessage).toHaveBeenCalledOnce())
    const idempotencyKey = mockPostSessionMessage.mock.calls[0]?.[0].idempotencyKey
    expect(idempotencyKey).toEqual(expect.any(String))

    mockLiveEntries = [sessionEntry({
      id: 'entry-user-before-ack',
      seq: 1,
      kind: 'user_message',
      display_text: 'Delivered first',
      output: {
        type: 'text',
        content: 'Delivered first',
        metadata: {
          role: 'user',
          receipt_id: 'accepted-receipt',
          idempotency_key: idempotencyKey,
        },
      },
    })]
    view.rerender(
      <QueryClientProvider client={view.queryClient}>
        <PanelFixture
          selectionOrder={selectionOrder}
          labId="lab-1"
          activeSessionId="session-1"
          labName="Athena"
          workspaces={connectedWorkspaces}
          workspacesLoading={false}
        />
      </QueryClientProvider>,
    )
    await waitFor(() => expect(screen.getAllByText('Delivered first')).toHaveLength(1))

    await act(async () => {
      acknowledgement.resolve(sessionMessageReceipt({ id: 'accepted-receipt' }))
    })
    expect(screen.getAllByText('Delivered first')).toHaveLength(1)
  })

  it('never commandeers an unrelated open Agent when the selected Agent closes during send', async () => {
    const user = userEvent.setup()
    const unrelatedOpenTranscript = {
      ...baseTranscript,
      id: 'transcript-2',
      ordinal: 2,
      display_name: 'Agent 2',
      starter_preview: 'Unrelated open agent',
      model_route_id: 'route-gpt-5',
      approval_mode: 'ask' as const,
      created_at: '2026-03-11T00:01:00Z',
    }
    const retryTranscript = {
      ...baseTranscript,
      id: 'transcript-3',
      ordinal: 3,
      display_name: 'Agent 3',
      starter_preview: 'Retry of Agent 1',
      created_at: '2026-03-11T00:02:00Z',
    }
    mockPostSessionMessage
      .mockImplementationOnce(async () => {
        mockTranscriptsBySessionId = {
          'session-1': [
            { ...baseTranscript, is_open: false, ended_at: '2026-03-11T00:02:00Z' },
            unrelatedOpenTranscript,
          ],
        }
        throw closedAgentError()
      })
      .mockResolvedValueOnce(sessionMessageReceipt({ agent_id: retryTranscript.id }))
    mockCreateSessionTranscript.mockResolvedValue(retryTranscript)

    renderComponent()

    await user.type(screen.getByPlaceholderText('Message session...'), 'Inspect the repo{enter}')

    await waitFor(() => {
      expect(mockPostSessionMessage).toHaveBeenNthCalledWith(1, expect.objectContaining({
        transcriptId: 'transcript-1',
      }))
      expect(mockPostSessionMessage).toHaveBeenNthCalledWith(2, expect.objectContaining({
        transcriptId: retryTranscript.id,
      }))
    })
    expect(mockCreateSessionTranscript).toHaveBeenCalledWith({
      labId: 'lab-1',
      sessionId: 'session-1',
      idempotencyKey: expect.any(String),
      modelRouteId: 'route-claude-3.7',
      approvalMode: baseTranscript.approval_mode,
    })
    expect(mockSetSessionTranscriptApprovalMode).not.toHaveBeenCalled()
  })

  it('queues freeform messages while the active session is processing', async () => {
    const user = userEvent.setup()
    mockSessions = [{ ...baseSession, status: 'processing' }]
    renderComponent()

    const input = screen.getByPlaceholderText('Message session...')
    expect(input).not.toBeDisabled()
    await user.type(input, 'Queue this intentionally{enter}')

    await waitFor(() => {
      expect(mockPostSessionMessage).toHaveBeenCalledWith(expect.objectContaining({
        labId: 'lab-1',
        sessionId: 'session-1',
        transcriptId: 'transcript-1',
        content: 'Queue this intentionally',
        attachments: [],
      }))
    })
  })

  it('does not show generic activity while a session message submit is awaiting acknowledgement', () => {
    mockPostSessionMessagePending = true

    renderComponent()

    expect(screen.queryByRole('status', { name: 'Agent activity' })).not.toBeInTheDocument()
  })

  it('does not show generic activity while acknowledged session work is queued', () => {
    mockTranscriptsBySessionId = {
      'session-1': [
        {
          ...baseTranscript,
          pending_directive_count: 1,
        },
      ],
    }
    mockSessionQueue = {
      pending_count: 1,
      manual_pending_count: 1,
      auto_pending_count: 0,
      groups: [],
    }

    renderComponent()

    expect(screen.queryByRole('status', { name: 'Agent activity' })).not.toBeInTheDocument()
  })

  it('does not show activity for a paused queued session message', () => {
    mockTranscriptsBySessionId = {
      'session-1': [
        {
          ...baseTranscript,
          pending_directive_count: 1,
        },
      ],
    }
    mockSessionQueue = {
      pending_count: 1,
      manual_pending_count: 1,
      auto_pending_count: 0,
      groups: [],
    }

    renderComponent()

    expect(screen.queryByRole('status', { name: 'Agent activity' })).not.toBeInTheDocument()
  })

  it('does not show session activity while a new agent tab is being created', () => {
    mockCreateSessionTranscriptPending = true

    renderComponent()

    expect(screen.queryByRole('status', { name: 'Agent activity' })).not.toBeInTheDocument()
    expect(screen.getByRole('button', { name: 'New agent' })).toBeDisabled()
  })

  it('disables New agent until the active session transcript list has loaded', async () => {
    const user = userEvent.setup()
    mockSessionTranscriptsLoading = true

    renderComponent()

    const newAgent = screen.getByRole('button', { name: 'New agent' })
    expect(newAgent).toBeDisabled()
    await user.click(newAgent)
    expect(mockCreateSessionTranscript).not.toHaveBeenCalled()
  })

  it('keeps queued-message details out of the composer', () => {
    mockSessionQueue = {
      pending_count: 1,
      manual_pending_count: 1,
      auto_pending_count: 0,
      groups: [
        {
          delivery_mode: 'manual',
          kind: 'user_message',
          source_run_id: null,
          coalescing_key: null,
          count: 1,
          directive_count: 1,
          latest_summary: 'Queue this intentionally',
          oldest_created_at: '2026-03-12T00:01:00Z',
          newest_created_at: '2026-03-12T00:01:00Z',
          directives: [
            {
              directive_id: 'directive-user-1',
              kind: 'user_message',
              delivery_mode: 'manual',
              source_event_id: 'event-user-1',
              source_run_id: null,
              coalescing_key: null,
              created_at: '2026-03-12T00:01:00Z',
              preview_text: 'Queue this intentionally',
              attachments: null,
            },
          ],
        },
      ],
    }
    renderComponent()

    expect(screen.queryByText('Queue this intentionally')).not.toBeInTheDocument()
    expect(screen.queryByText('Queued messages')).not.toBeInTheDocument()
  })

  it('renders agent tabs for the active session', () => {
    mockTranscriptsBySessionId = {
      'session-1': [
        baseTranscript,
        {
          ...baseTranscript,
          id: 'transcript-2',
          ordinal: 2,
          display_name: 'Agent 2',
          created_at: '2026-03-11T00:01:00Z',
        },
      ],
    }

    renderComponent()

    expect(screen.getByRole('button', { name: 'Agent 1' })).toBeInTheDocument()
    expect(screen.getByRole('button', { name: 'Agent 2' })).toBeInTheDocument()
    expect(screen.queryByRole('button', { name: 'Delete session' })).not.toBeInTheDocument()
  })

  it('copies an owned Agent ID without selecting that Agent', async () => {
    mockTranscriptsBySessionId = {
      'session-1': [
        baseTranscript,
        {
          ...baseTranscript,
          id: 'transcript-2',
          ordinal: 2,
          display_name: 'Agent 2',
          created_at: '2026-03-11T00:01:00Z',
        },
      ],
    }

    renderComponent()

    expect(screen.getByRole('button', { name: 'Agent 2' })).toHaveAttribute('aria-current', 'page')
    const copyButton = screen.getByRole('button', { name: 'Copy Agent ID for Agent 1' })
    fireEvent.click(copyButton)

    expect(mockClipboardWriteText).toHaveBeenCalledOnce()
    expect(mockClipboardWriteText).toHaveBeenCalledWith('transcript-1')
    expect(screen.getByRole('button', { name: 'Agent 2' })).toHaveAttribute('aria-current', 'page')
    await waitFor(() => expect(copyButton).toHaveAttribute('title', 'Agent ID copied'))
  })

  it('uses each selected Agent approval mode when switching and sending', async () => {
    const user = userEvent.setup()
    const askTranscript: SessionTranscriptSummary = {
      ...baseTranscript,
      id: 'transcript-2',
      ordinal: 2,
      display_name: 'Agent 2',
      approval_mode: 'ask',
      created_at: '2026-03-11T00:01:00Z',
    }
    mockTranscriptsBySessionId = {
      'session-1': [baseTranscript, askTranscript],
    }
    mockPostSessionMessage.mockResolvedValue(sessionMessageReceipt())

    renderComponent()

    await user.click(screen.getByRole('button', { name: 'Agent 1' }))
    expect(screen.getByText('skip')).toBeInTheDocument()
    await user.type(screen.getByPlaceholderText('Message session...'), 'Send with skip{enter}')

    await user.click(screen.getByRole('button', { name: 'Agent 2' }))
    expect(screen.getByText('ask')).toBeInTheDocument()
    await user.type(screen.getByPlaceholderText('Message session...'), 'Send with ask{enter}')

    await waitFor(() => {
      expect(mockPostSessionMessage).toHaveBeenNthCalledWith(1, expect.objectContaining({
        transcriptId: 'transcript-1',
        content: 'Send with skip',
      }))
      expect(mockPostSessionMessage).toHaveBeenNthCalledWith(2, expect.objectContaining({
        transcriptId: 'transcript-2',
        content: 'Send with ask',
      }))
    })
    expect(mockSetSessionTranscriptApprovalMode).not.toHaveBeenCalled()
  })

  it('scrolls the agent tab strip horizontally on mouse wheel', () => {
    mockTranscriptsBySessionId = {
      'session-1': [
        baseTranscript,
        {
          ...baseTranscript,
          id: 'transcript-2',
          ordinal: 2,
          display_name: 'Agent 2',
          created_at: '2026-03-11T00:01:00Z',
        },
      ],
    }
    renderComponent()

    const scrollContainer = screen.getByTestId('session-agent-tab-scroll')
    Object.defineProperty(scrollContainer, 'scrollWidth', {
      configurable: true,
      value: 500,
    })
    Object.defineProperty(scrollContainer, 'clientWidth', {
      configurable: true,
      value: 200,
    })

    expect(scrollContainer.scrollLeft).toBe(0)
    fireEvent.wheel(scrollContainer, { deltaY: 48 })
    expect(scrollContainer.scrollLeft).toBe(48)
  })

  it('closes an agent from its tab action', async () => {
    const user = userEvent.setup()
    mockTranscriptsBySessionId = {
      'session-1': [
        baseTranscript,
        {
          ...baseTranscript,
          id: 'transcript-2',
          ordinal: 2,
          display_name: 'Agent 2',
          created_at: '2026-03-11T00:01:00Z',
        },
      ],
    }
    renderComponent()

    await user.click(screen.getByRole('button', { name: 'Close Agent 1' }))

    await waitFor(() => {
      expect(mockCloseSessionTranscript).toHaveBeenCalledWith({
        labId: 'lab-1',
        sessionId: 'session-1',
        transcriptId: 'transcript-1',
        operationId: expect.any(String),
      })
    })
  })

  it('waits for a pending permission-mode write before closing the Agent', async () => {
    const user = userEvent.setup()
    const pendingModeChange = deferred<SessionMutationStateResponse>()
    mockSetSessionTranscriptApprovalMode.mockImplementation(() => pendingModeChange.promise)
    renderComponent()

    const input = screen.getByPlaceholderText('Message session...')
    await user.click(input)
    await user.keyboard('{Shift>}{Tab}{/Shift}')
    await waitFor(() => {
      expect(mockSetSessionTranscriptApprovalMode).toHaveBeenCalled()
    })

    await user.click(screen.getByRole('button', { name: 'Close Agent 1' }))
    expect(mockCloseSessionTranscript).not.toHaveBeenCalled()

    await act(async () => {
      pendingModeChange.resolve(sessionMutationStateResponse({
        transcript: { approval_mode: 'ask' },
      }))
      await pendingModeChange.promise
    })
    await waitFor(() => {
      expect(mockCloseSessionTranscript).toHaveBeenCalledWith({
        labId: 'lab-1',
        sessionId: 'session-1',
        transcriptId: 'transcript-1',
        operationId: expect.any(String),
      })
    })
  })

  it('does not let one Agent permission-mode write block sending in another Agent', async () => {
    const user = userEvent.setup()
    const pendingModeChange = deferred<SessionMutationStateResponse>()
    mockSetSessionTranscriptApprovalMode.mockImplementation(() => pendingModeChange.promise)
    mockPostSessionMessage.mockResolvedValue(sessionMessageReceipt({ agent_id: 'transcript-2' }))
    mockTranscriptsBySessionId = {
      'session-1': [
        baseTranscript,
        {
          ...baseTranscript,
          id: 'transcript-2',
          ordinal: 2,
          display_name: 'Agent 2',
          approval_mode: 'ask',
          created_at: '2026-03-11T00:01:00Z',
        },
      ],
    }
    renderComponent()

    await user.click(screen.getByRole('button', { name: 'Agent 1' }))
    const firstAgentInput = screen.getByPlaceholderText('Message session...')
    await user.click(firstAgentInput)
    await user.keyboard('{Shift>}{Tab}{/Shift}')
    await waitFor(() => {
      expect(mockSetSessionTranscriptApprovalMode).toHaveBeenCalledWith(expect.objectContaining({
        transcriptId: 'transcript-1',
        approvalMode: 'ask',
      }))
    })

    await user.click(screen.getByRole('button', { name: 'Agent 2' }))
    await user.type(screen.getByPlaceholderText('Message session...'), 'Send in Agent 2{enter}')

    await waitFor(() => {
      expect(mockPostSessionMessage).toHaveBeenCalledWith(expect.objectContaining({
        transcriptId: 'transcript-2',
        content: 'Send in Agent 2',
      }))
    })

    await act(async () => {
      pendingModeChange.resolve(sessionMutationStateResponse({
        transcript: { approval_mode: 'ask' },
      }))
      await pendingModeChange.promise
    })
  })

  it('hides the last agent immediately and shows the no-agent empty state before close resolves', async () => {
    const user = userEvent.setup()
    const pendingClose = deferred<SessionMutationStateResponse>()
    mockCloseSessionTranscript.mockImplementation(() => pendingClose.promise)
    mockCreateSessionTranscript.mockResolvedValue({
      ...baseTranscript,
      id: 'transcript-2',
      ordinal: 2,
      display_name: 'Agent 2',
    })

    renderComponent()

    await user.click(screen.getByRole('button', { name: 'Close Agent 1' }))

    expect(mockCloseSessionTranscript).toHaveBeenCalledWith({
      labId: 'lab-1',
      sessionId: 'session-1',
      transcriptId: 'transcript-1',
      operationId: expect.any(String),
    })
    expect(screen.getByText('No active agents')).toBeInTheDocument()
    expect(screen.queryByPlaceholderText('Message session...')).not.toBeInTheDocument()
    expect(screen.getByRole('button', { name: 'New agent' })).not.toBeDisabled()

    await user.click(screen.getByRole('button', { name: 'New agent' }))

    expect(mockCreateSessionTranscript).toHaveBeenCalledWith({
      labId: 'lab-1',
      sessionId: 'session-1',
      idempotencyKey: expect.any(String),
      modelRouteId: 'route-claude-3.7',
      approvalMode: 'skip',
    })

    pendingClose.resolve(sessionMutationStateResponse({
      status: 'closed',
      transcript: {
        id: 'transcript-1',
        is_open: false,
        ended_at: '2026-03-11T00:02:00Z',
      },
      session: {
        open_transcript_id: null,
      },
    }))

    await waitFor(() => {
      expect(screen.getByRole('button', { name: 'Agent 2' })).toBeInTheDocument()
    })
  })

  it('still queues messages when an active scheduling turn is visible', async () => {
    const user = userEvent.setup()
    mockSessions = [{
      ...baseSession,
      status: 'idle',
      active_runtime: {
        turn_id: 'turn-1',
        turn_index: 1,
        turn_phase: 'scheduling',
        active_pending_request: null,
        active_tool_calls: [],
        active_tool_call_count: 0,
      },
    }]
    renderComponent()

    const input = screen.getByPlaceholderText('Message session...')
    expect(input).not.toBeDisabled()
    await user.type(input, 'Queue after scheduling{enter}')

    await waitFor(() => {
      expect(mockPostSessionMessage).toHaveBeenCalledWith(expect.objectContaining({
        labId: 'lab-1',
        sessionId: 'session-1',
        transcriptId: 'transcript-1',
        content: 'Queue after scheduling',
        attachments: [],
      }))
    })
  })

  it('persists the selected Agent permission mode as soon as the composer toggle changes', async () => {
    const user = userEvent.setup()
    renderComponent()

    const input = screen.getByPlaceholderText('Message session...')
    await user.click(input)
    await user.keyboard('{Shift>}{Tab}{/Shift}')

    await waitFor(() => {
      expect(mockSetSessionTranscriptApprovalMode).toHaveBeenCalledWith({
        labId: 'lab-1',
        sessionId: 'session-1',
        transcriptId: 'transcript-1',
        idempotencyKey: expect.any(String),
        approvalMode: 'ask',
      })
    })
    expect(mockPostSessionMessage).not.toHaveBeenCalled()

    await user.type(input, 'Inspect the repo{enter}')
    await waitFor(() => {
      expect(mockPostSessionMessage).toHaveBeenCalledWith(expect.objectContaining({
        labId: 'lab-1',
        sessionId: 'session-1',
        transcriptId: 'transcript-1',
        content: 'Inspect the repo',
        attachments: [],
      }))
    })
    expect(mockSetSessionTranscriptApprovalMode).toHaveBeenCalledTimes(1)
  })

  it('routes simultaneous delegated decisions to their original Agents and checkouts', async () => {
    const user = userEvent.setup()
    mockTranscriptsBySessionId['session-1'] = [{
      ...baseTranscript,
      delegated_requests: ['a', 'b'].map((suffix, index) => ({
        agentId: 'child-' + suffix, agentOrdinal: index + 2, agentName: 'Reviewer ' + suffix,
        sessionId: 'alternative-' + suffix, sessionTitle: 'Experiment ' + suffix,
        repo: 'training', branch: 'trial-' + suffix, worktree: '/trees/' + suffix,
        pending: {
          request_id: suffix, kind: 'permission_request', state: 'pending',
          ordinal: 1, total: 1, question: null, permission: {
            request_id: suffix, kind: 'tool', summary: 'Apply changes ' + suffix,
            reason: 'Human decision', tool_name: 'exec_command', cwd: null,
          },
        },
      })),
    }]
    renderComponent()
    expect(screen.getByText(/Reviewer b · Experiment b/)).toBeInTheDocument()
    expect(screen.getByText('training · trial-b · /trees/b')).toBeInTheDocument()
    await user.click(screen.getAllByRole('button', { name: 'Accept (y)' })[1])
    expect(mockRespondToSessionPermissionRequest).toHaveBeenCalledWith({
      labId: 'lab-1', sessionId: 'alternative-b', transcriptId: 'child-b',
      requestId: 'b', approved: true, idempotencyKey: expect.any(String),
    })
  })

  it('routes a nested question to the child and discards the card on a fresh snapshot', async () => {
    const user = userEvent.setup()
    mockTranscriptsBySessionId['session-1'] = [{
      ...baseTranscript,
      delegated_requests: [{
        agentId: 'grandchild', agentOrdinal: 3, agentName: 'Evaluator',
        sessionId: 'session-3', sessionTitle: 'Alternative',
        repo: undefined, branch: undefined, worktree: undefined,
        pending: {
          request_id: 'decision', kind: 'session_question', state: 'pending',
          ordinal: 1, total: 1, permission: null,
          question: {
            request_id: 'decision',
            questions: [{
              id: 'env', header: 'Environment', question: 'Which target?',
              options: [{ label: 'Staging', description: 'Use the staging environment.' }],
              multi_select: false, allow_other: true, secret: false,
            }],
          },
        },
      }],
    }]
    const first = renderComponent()
    expect(screen.getByText(/Evaluator · Alternative/)).toBeInTheDocument()
    await user.click(screen.getByText('Staging'))
    expect(mockRespondToSessionUserInputRequest).toHaveBeenCalledWith({
      labId: 'lab-1', sessionId: 'session-3', transcriptId: 'grandchild',
      requestId: 'decision', answers: { env: 'Staging' }, idempotencyKey: expect.any(String),
    })
    first.unmount()
    mockTranscriptsBySessionId['session-1'] = [baseTranscript]
    renderComponent()
    expect(screen.queryByText('Which target?')).not.toBeInTheDocument()
  })

  it('shows active subagents for the current agent and opens them on click', async () => {
    const user = userEvent.setup()
    const onOpenAgent = vi.fn()
    mockTranscriptsBySessionId['session-1'] = [{
      ...baseTranscript,
      children: [
        {
          id: 'child-1',
          sessionId: 'session-1',
          parentAgentId: baseTranscript.id,
          ordinal: 3,
          displayName: 'Agent 3',
          starterPreview: 'Inspect loss spike',
          status: 'running',
          pendingCount: 0,
          activity: 'model',
        },
        {
          id: 'child-2',
          sessionId: 'session-2',
          parentAgentId: baseTranscript.id,
          ordinal: 4,
          displayName: 'Loss auditor',
          starterPreview: 'Check gradients',
          status: 'idle',
          pendingCount: 0,
        },
      ],
    }]
    const first = renderComponent({ onOpenAgent })
    const section = screen.getByTestId('active-subagents')
    expect(within(section).getByText('3. Inspect loss spike')).toBeInTheDocument()
    expect(within(section).getByText('Loss auditor')).toBeInTheDocument()
    expect(within(section).queryByText('model')).not.toBeInTheDocument()
    await user.click(within(section).getByRole('button', { name: 'Loss auditor' }))
    expect(onOpenAgent).toHaveBeenCalledWith({ sessionId: 'session-2', agentId: 'child-2' })

    first.unmount()
    mockTranscriptsBySessionId['session-1'] = [baseTranscript]
    renderComponent({ onOpenAgent })
    expect(screen.queryByTestId('active-subagents')).not.toBeInTheDocument()
  })

  it('goes back instead of closing when hitting X on a non-root subagent tab', async () => {
    const user = userEvent.setup()
    const onActiveTranscriptChange = vi.fn()
    const childTranscript: SessionTranscriptSummary = {
      ...baseTranscript,
      id: 'subagent-1',
      ordinal: 3,
      display_name: 'Subagent 1',
      parent_agent_id: baseTranscript.id,
      status: 'running',
      is_open: true,
    }
    mockTranscriptsBySessionId['session-1'] = [baseTranscript]
    mockExactTranscriptsById['subagent-1'] = childTranscript

    renderComponent({
      activeTranscriptId: 'subagent-1',
      onActiveTranscriptChange,
    })

    const backButton = screen.getByRole('button', { name: 'Go back from Subagent 1' })
    expect(backButton).toBeEnabled()
    await user.click(backButton)

    expect(mockCloseSessionTranscript).not.toHaveBeenCalled()
    expect(onActiveTranscriptChange).toHaveBeenCalledWith(baseTranscript.id)
  })

  it('surfaces pending permission requests and sends approval responses', async () => {
    const user = userEvent.setup()
    mockSessions = [{
      ...baseSession,
      active_runtime: {
        turn_id: 'turn-1',
        turn_index: 1,
        turn_phase: 'waiting_approval',
        active_tool_calls: [
          { turn_call_id: 'later', tool_index: 1, tool_name: 'athena_run_get', state: 'planned' },
        ],
        active_tool_call_count: 1,
        active_pending_request: {
          request_id: 'req-1',
          kind: 'permission_request',
          state: 'pending',
          ordinal: 1,
          total: 2,
          question: null,
          permission: {
            request_id: 'req-1',
            kind: 'tool',
            summary: 'Session wants to use athena_run_get.',
            reason: 'Approval is required before this tool can run.',
            tool_name: 'athena_run_get',
            parameters: { action: 'list' },
          },
        },
      },
    }]

    renderComponent()

    expect(screen.getAllByText('Session wants to use athena_run_get.').length).toBeGreaterThan(0)
    expect(screen.getByText('1/2')).toBeInTheDocument()
    expect(screen.queryByRole('status', { name: 'Agent activity' })).not.toBeInTheDocument()

    await user.click(screen.getByRole('button', { name: 'Accept (y)' }))

    await waitFor(() => {
      expect(mockRespondToSessionPermissionRequest).toHaveBeenCalledWith({
        labId: 'lab-1',
        sessionId: 'session-1',
        transcriptId: 'transcript-1',
        requestId: 'req-1',
        idempotencyKey: expect.any(String),
        approved: true,
      })
    })
  })

  it('renders one pending control in the footer using the hydrated durable request', async () => {
    const user = userEvent.setup()
    mockSessions = [{
      ...baseSession,
      active_runtime: {
        turn_id: 'turn-1',
        turn_index: 1,
        turn_phase: 'waiting_approval',
        active_tool_calls: [],
        active_tool_call_count: 0,
        active_pending_request: {
          request_id: 'req-hydrated',
          kind: 'permission_request',
          state: 'pending',
          ordinal: 1,
          total: 1,
          question: null,
          permission: {
            request_id: 'req-hydrated',
            kind: 'command',
            summary: 'stale active projection',
            command: ['wrong'],
          },
        },
      },
    }]
    mockEntries = [sessionEntry({
      id: 'durable-request',
      seq: 5,
      kind: 'permission_request',
      display_text: 'Run canonical command?',
      output: {
        type: 'agent_interaction',
        content: 'Run canonical command?',
        interaction: {
          kind: 'approval_request',
          request_id: 'req-hydrated',
          approval_kind: 'command',
          summary: 'Run canonical command?',
          command: ['git', 'status'],
          file_changes: [],
          ordinal: 1,
          total: 1,
        },
        metadata: { entry_id: 'durable-request', seq: 5, kind: 'permission_request' },
      },
    })]

    renderComponent()

    expect(screen.getAllByRole('button', { name: 'Accept (y)' })).toHaveLength(1)
    expect(screen.getAllByText('Run canonical command?')).toHaveLength(2)
    expect(screen.queryByText('stale active projection')).not.toBeInTheDocument()
    expect(screen.queryByPlaceholderText('Message session...')).not.toBeInTheDocument()

    await user.click(screen.getByRole('button', { name: 'Accept (y)' }))
    await waitFor(() => {
      expect(mockRespondToSessionPermissionRequest).toHaveBeenCalledWith(expect.objectContaining({
        requestId: 'req-hydrated',
        approved: true,
      }))
    })
  })

  it('does not resurrect controls from a stale pending summary after the durable response', () => {
    mockSessions = [{
      ...baseSession,
      active_runtime: {
        turn_id: 'turn-1',
        turn_index: 1,
        turn_phase: 'waiting_approval',
        active_tool_calls: [],
        active_tool_call_count: 0,
        active_pending_request: {
          request_id: 'req-resolved',
          kind: 'permission_request',
          state: 'pending',
          ordinal: 1,
          total: 1,
          question: null,
          permission: {
            request_id: 'req-resolved',
            kind: 'command',
            summary: 'stale pending summary',
            command: ['wrong'],
          },
        },
      },
    }]
    mockEntries = [
      sessionEntry({
        id: 'durable-request',
        seq: 5,
        kind: 'permission_request',
        display_text: 'Run canonical command?',
        output: {
          type: 'agent_interaction',
          content: 'Run canonical command?',
          interaction: {
            kind: 'approval_request',
            request_id: 'req-resolved',
            approval_kind: 'command',
            summary: 'Run canonical command?',
            command: ['git', 'status'],
            file_changes: [],
            ordinal: 1,
            total: 1,
          },
          metadata: { entry_id: 'durable-request', seq: 5 },
        },
      }),
      sessionEntry({
        id: 'durable-response',
        seq: 6,
        kind: 'manual_response',
        display_text: 'Approved',
        output: {
          type: 'agent_interaction',
          content: 'Approved',
          interaction: {
            kind: 'approval_response',
            request_id: 'req-resolved',
            approved: true,
          },
          metadata: { entry_id: 'durable-response', seq: 6 },
        },
      }),
    ]

    renderComponent()

    expect(screen.getByText('Run canonical command?')).toBeInTheDocument()
    expect(screen.getByText('Approved')).toBeInTheDocument()
    expect(screen.queryByText('Approved request.')).not.toBeInTheDocument()
    expect(screen.queryByRole('button', { name: 'Accept (y)' })).not.toBeInTheDocument()
    expect(screen.queryByRole('button', { name: 'Reject (n)' })).not.toBeInTheDocument()
    expect(screen.queryByText('stale pending summary')).not.toBeInTheDocument()
  })

  it('shows activity instead of approval controls after a permission response is queued', () => {
    mockSessions = [{
      ...baseSession,
      active_runtime: {
        turn_id: 'turn-1',
        turn_index: 1,
        turn_phase: 'waiting_approval',
        active_tool_calls: [],
        active_tool_call_count: 0,
        active_pending_request: {
          request_id: 'req-1',
          kind: 'permission_request',
          state: 'response_queued',
          ordinal: 1,
          total: 1,
          question: null,
          permission: {
            request_id: 'req-1',
            kind: 'tool',
            summary: 'Session wants to use athena_run_get.',
            reason: 'Approval is required before this tool can run.',
            tool_name: 'athena_run_get',
            parameters: { action: 'list' },
          },
        },
      },
    }]

    renderComponent()

    expect(screen.getByRole('status', { name: 'Agent activity' })).toBeInTheDocument()
    expect(screen.queryByRole('button', { name: 'Accept (y)' })).not.toBeInTheDocument()
  })

  it('settles activity on assistant commit until authoritative state advances', async () => {
    const activeRuntime = {
      turn_id: 'turn-1',
      turn_index: 1,
      turn_phase: 'model_running',
      active_pending_request: null,
      active_tool_calls: [],
      active_tool_call_count: 0,
    }
    mockSessions = [{
      ...baseSession,
      status: 'processing',
      active_runtime: activeRuntime,
    }]

    renderComponent()
    expect(screen.getByRole('status', { name: 'Agent activity' })).toBeInTheDocument()

    const handlers = vi.mocked(useSessionStream).mock.calls.at(-1)?.[4]
    expect(handlers?.onAssistantTextCommit).toBeDefined()
    expect(handlers?.onSessionUpdate).toBeDefined()
    if (!handlers?.onAssistantTextCommit || !handlers.onSessionUpdate) {
      throw new Error('Expected session activity stream handlers')
    }

    await act(async () => {
      handlers.onAssistantTextCommit?.({
        directive_id: 'directive-1',
        stream_id: 'stream-1',
        entry: sessionEntry({ id: 'assistant-1', seq: 2 }),
      })
    })
    expect(screen.queryByRole('status', { name: 'Agent activity' })).not.toBeInTheDocument()

    await act(async () => {
      handlers.onSessionUpdate?.(
        { ...baseSession, status: 'processing', active_runtime: activeRuntime },
        { ...baseTranscript, status: 'processing', active_runtime: activeRuntime },
      )
    })
    expect(screen.queryByRole('status', { name: 'Agent activity' })).not.toBeInTheDocument()

    await act(async () => {
      handlers.onSessionUpdate?.(
        {
          ...baseSession,
          status: 'processing',
          active_runtime: { ...activeRuntime, turn_id: 'turn-2', turn_index: 2 },
        },
        {
          ...baseTranscript,
          status: 'processing',
          active_runtime: { ...activeRuntime, turn_id: 'turn-2', turn_index: 2 },
        },
      )
    })
    expect(screen.getByRole('status', { name: 'Agent activity' })).toBeInTheDocument()
  })

  it('keeps activity visible while committed assistant text hands off to tool work', async () => {
    mockSessions = [{
      ...baseSession,
      status: 'processing',
      active_runtime: {
        turn_id: 'turn-1',
        turn_index: 1,
        turn_phase: 'scheduling',
        active_pending_request: null,
        active_tool_calls: [{
          turn_call_id: 'turn-call-1',
          tool_index: 0,
          tool_use_id: 'call-1',
          tool_name: 'athena_run_plan',
          state: 'planned',
        }],
        active_tool_call_count: 1,
      },
    }]

    renderComponent()
    const handlers = vi.mocked(useSessionStream).mock.calls.at(-1)?.[4]
    expect(handlers?.onAssistantTextCommit).toBeDefined()

    await act(async () => {
      handlers?.onAssistantTextCommit?.({
        directive_id: 'directive-1',
        stream_id: 'stream-1',
        entry: sessionEntry({ id: 'assistant-1', seq: 2 }),
      })
    })

    expect(screen.getByRole('status', { name: 'Agent activity' })).toBeInTheDocument()
  })

  it('overlays active runtime state onto committed tool rows', () => {
    mockEntries = [sessionEntry({
      id: 'entry-tool-1',
      kind: 'tool_call',
      display_text: null,
      payload: {
        name: 'athena_run_get',
        tool_use_id: 'call-1',
        tool_index: 0,
      },
      output: {
        type: 'tool_call',
        content: 'Using tool: athena_run_get',
        metadata: {
          tool_name: 'athena_run_get',
          entry_id: 'entry-tool-1',
          seq: 1,
          role: 'assistant',
          tool_use_id: 'call-1',
          tool_index: 0,
        },
      },
    })]
    mockSessions = [{
      ...baseSession,
      status: 'idle',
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
            tool_name: 'athena_run_get',
            state: 'running',
          },
        ],
        active_tool_call_count: 1,
      },
    }]

    renderComponent()

    expect(screen.getByText('Run Get')).toBeInTheDocument()
    expect(screen.getByText('Running')).toBeInTheDocument()
    expect(screen.queryByRole('status', { name: 'Agent activity' })).not.toBeInTheDocument()
  })

  it('renders committed tool rows with non-running live states without claiming they are running', () => {
    mockEntries = [sessionEntry({
      id: 'entry-tool-1',
      kind: 'tool_call',
      display_text: null,
      payload: {
        name: 'apply_patch',
        tool_use_id: 'call-1',
        tool_index: 0,
      },
      output: {
        type: 'tool_call',
        content: 'Using tool: apply_patch',
        metadata: {
          tool_name: 'apply_patch',
          entry_id: 'entry-tool-1',
          seq: 1,
          role: 'assistant',
          tool_use_id: 'call-1',
          tool_index: 0,
        },
      },
    })]
    mockSessions = [{
      ...baseSession,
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
            state: 'ready',
          },
        ],
        active_tool_call_count: 1,
      },
    }]

    renderComponent()

    expect(screen.getByText('Apply Patch')).toBeInTheDocument()
    expect(screen.getByText('Ready')).toBeInTheDocument()
    expect(screen.queryByText('Running')).not.toBeInTheDocument()
  })

  it('turns a live question into a single answer control when the waiting snapshot arrives', async () => {
    const user = userEvent.setup()
    const question = {
      header: 'Purpose', question: 'Which task?', multi_select: false, allow_other: false, secret: false,
      options: [
        { label: 'Testing', description: 'Test the change' },
        { label: 'Review', description: 'Review the change' },
      ],
    }
    mockTranscriptsBySessionId['session-1'] = [{ ...baseTranscript, status: 'processing' }]
    mockLiveEntries = [sessionEntry({
      kind: 'session_question',
      display_text: question.question,
      output: {
        type: 'agent_interaction', content: question.question,
        interaction: {
          kind: 'question_request', request_id: 'ask', ordinal: 1, total: 1,
          questions: [{ ...question, question_id: 'purpose' }],
        },
        metadata: { entry_id: 'entry-1', seq: 1 },
      },
    })]
    const view = renderComponent()
    expect(screen.getByRole('status', { name: 'Agent activity' })).toBeInTheDocument()
    expect(screen.queryByRole('button', { name: /Testing/ })).not.toBeInTheDocument()

    const waiting = agentWire({
      ...baseTranscript, status: 'waiting',
      active_runtime: {
        turn_id: 'turn-1', turn_index: 1, turn_phase: 'waiting_session_question',
        active_tool_calls: [], active_tool_call_count: 0,
        active_pending_request: {
          kind: 'session_question', state: 'pending', request_id: 'ask', ordinal: 1, total: 1,
          permission: null, question: { request_id: 'ask', questions: [{ ...question, id: 'purpose' }] },
        },
      },
    })
    mockTranscriptsBySessionId['session-1'] = [agentSummary(fromJson(AgentSummarySchema, waiting))]
    view.rerender(
      <QueryClientProvider client={view.queryClient}>
        <PanelFixture selectionOrder={selectionOrder} labId="lab-1" activeSessionId="session-1"
          labName="Athena" workspaces={connectedWorkspaces} workspacesLoading={false} />
      </QueryClientProvider>,
    )
    expect(screen.getByText('Which task?')).toBeInTheDocument()
    expect(screen.queryByRole('status', { name: 'Agent activity' })).not.toBeInTheDocument()
    expect(screen.queryByPlaceholderText('Message session...')).not.toBeInTheDocument()
    await user.click(screen.getByRole('button', { name: /Testing/ }))
    expect(mockRespondToSessionUserInputRequest).toHaveBeenCalledExactlyOnceWith({
      labId: 'lab-1', sessionId: 'session-1', transcriptId: 'transcript-1',
      requestId: 'ask', answers: { purpose: 'Testing' }, idempotencyKey: expect.any(String),
    })
  })

  it('surfaces pending session questions from active runtime state', () => {
    mockSessions = [{
      ...baseSession,
      active_runtime: {
        turn_id: 'turn-2',
        turn_index: 2,
        turn_phase: 'waiting_session_question',
        active_tool_calls: [],
        active_tool_call_count: 0,
        active_pending_request: {
          request_id: 'question-1',
          kind: 'session_question',
          state: 'pending',
          ordinal: 1,
          total: 1,
          permission: null,
          question: {
            request_id: 'question-1',
            questions: [
              {
                id: 'env',
                header: 'Environment',
                question: 'Which environment should Athena target?',
                options: [
                  { label: 'Staging', description: 'Use the staging environment.' },
                ],
                multi_select: false,
                allow_other: true,
                secret: false,
              },
            ],
          },
        },
      },
    }]

    renderComponent()

    expect(screen.getByText('Which environment should Athena target?')).toBeInTheDocument()
  })

  it('appends streamed session deltas for the same stream', async () => {
    mockSessions = [{ ...baseSession, status: 'processing' }]
    renderComponent()

    const streamMock = vi.mocked(useSessionStream)
    const handlers = streamMock.mock.calls.at(-1)?.[4]
    expect(handlers).toBeDefined()
    if (!handlers) {
      throw new Error('Expected session stream handlers to be defined')
    }
    const onAssistantTextDelta = handlers.onAssistantTextDelta
    expect(onAssistantTextDelta).toBeDefined()
    if (!onAssistantTextDelta) {
      throw new Error('Expected session text delta handler to be defined')
    }

    await act(async () => {
      onAssistantTextDelta({
        directive_id: 'directive-1',
        stream_id: 'stream-1',
        delta: 'Hello',
      })
      onAssistantTextDelta({
        directive_id: 'directive-1',
        stream_id: 'stream-1',
        delta: ' world',
      })
    })

    expect(screen.getByText('Hello world')).toBeInTheDocument()
  })

  it('keeps streamed text and shows the canonical error when Stop is rejected', async () => {
    const stop = deferred<unknown>()
    mockTranscriptsBySessionId = {
      'session-1': [{ ...baseTranscript, status: 'processing' }],
    }
    mockStopSessionTranscript.mockImplementation(() => stop.promise)
    renderComponent()
    const handlers = vi.mocked(useSessionStream).mock.calls.at(-1)?.[4]
    if (!handlers?.onAssistantTextDelta) {
      throw new Error('Expected session text delta handler to be defined')
    }

    act(() => {
      handlers.onAssistantTextDelta?.({
        directive_id: 'directive-1',
        stream_id: 'stream-1',
        delta: 'Keep this partial response',
      })
    })
    fireEvent.keyDown(window, { key: 'c', ctrlKey: true })

    expect(mockStopSessionTranscript).toHaveBeenCalledWith({
      labId: 'lab-1',
      sessionId: 'session-1',
      transcriptId: 'transcript-1',
      idempotencyKey: expect.any(String),
    })
    expect(screen.getByText('Keep this partial response')).toBeInTheDocument()

    await act(async () => {
      stop.reject(unavailableApiError('Could not stop this agent.'))
    })

    expect(await screen.findByRole('alert')).toHaveTextContent('Could not stop this agent.')
    expect(screen.getByText('Keep this partial response')).toBeInTheDocument()
  })

  it('clears streamed text only after Stop is accepted', async () => {
    const stop = deferred<unknown>()
    mockTranscriptsBySessionId = {
      'session-1': [{ ...baseTranscript, status: 'processing' }],
    }
    mockStopSessionTranscript.mockImplementation(() => stop.promise)
    renderComponent()
    const handlers = vi.mocked(useSessionStream).mock.calls.at(-1)?.[4]
    if (!handlers?.onAssistantTextDelta) {
      throw new Error('Expected session text delta handler to be defined')
    }

    act(() => {
      handlers.onAssistantTextDelta?.({
        directive_id: 'directive-1',
        stream_id: 'stream-1',
        delta: 'Clear after acceptance',
      })
    })
    fireEvent.keyDown(window, { key: 'c', ctrlKey: true })

    expect(screen.getByText('Clear after acceptance')).toBeInTheDocument()
    await act(async () => {
      stop.resolve(undefined)
    })
    expect(screen.queryByText('Clear after acceptance')).not.toBeInTheDocument()
    expect(screen.queryByRole('alert')).not.toBeInTheDocument()
  })

  it('does not render a stale streamed copy after the committed transcript entry is loaded', async () => {
    mockSessions = [{ ...baseSession, status: 'processing' }]
    renderComponent()

    const streamMock = vi.mocked(useSessionStream)
    const handlers = streamMock.mock.calls.at(-1)?.[4]
    expect(handlers?.onAssistantTextDelta).toBeDefined()
    if (!handlers?.onAssistantTextDelta) {
      throw new Error('Expected session text delta handler to be defined')
    }

    await act(async () => {
      handlers.onAssistantTextDelta?.({
        directive_id: 'directive-1',
        stream_id: 'directive-1:occurrence-1:text:0',
        delta: 'Committed text',
      })
    })

    expect(screen.getByText('Committed text')).toBeInTheDocument()

    mockEntries = [
      sessionEntry({
        id: 'committed-entry',
        seq: 1,
        directive_id: 'directive-1',
        payload: { text: 'Committed text', stream_key: 'text:0' },
      }),
    ]

    await act(async () => {
      handlers.onAssistantTextDelta?.({
        directive_id: 'directive-1',
        stream_id: 'noop',
        delta: '',
      })
    })

    expect(screen.getAllByText('Committed text')).toHaveLength(1)
  })

  it('shows later model responses when a provider reuses its stream key', async () => {
    mockSessions = [{ ...baseSession, status: 'processing' }]
    mockEntries = [
      sessionEntry({
        id: 'first-response',
        seq: 1,
        payload: {
          text: 'First response',
          stream_key: 'anthropic:text:0',
          stream_id: 'directive-1:occurrence-1:anthropic:text:0',
        },
      }),
    ]
    renderComponent()

    const handlers = vi.mocked(useSessionStream).mock.calls.at(-1)?.[4]
    expect(handlers?.onAssistantTextDelta).toBeDefined()
    if (!handlers?.onAssistantTextDelta) {
      throw new Error('Expected session text delta handler to be defined')
    }

    await act(async () => {
      handlers.onAssistantTextDelta?.({
        directive_id: 'directive-1',
        stream_id: 'directive-1:occurrence-2:anthropic:text:0',
        delta: 'Second response',
      })
    })

    expect(screen.getByText('First response')).toBeInTheDocument()
    expect(screen.getByText('Second response')).toBeInTheDocument()
  })

  it('clears uncommitted streamed session text when the session becomes idle', async () => {
    mockSessions = [{ ...baseSession, status: 'processing' }]
    renderComponent()

    const streamMock = vi.mocked(useSessionStream)
    const handlers = streamMock.mock.calls.at(-1)?.[4]
    expect(handlers?.onAssistantTextDelta).toBeDefined()
    expect(handlers?.onSessionUpdate).toBeDefined()
    if (!handlers?.onAssistantTextDelta || !handlers.onSessionUpdate) {
      throw new Error('Expected session stream handlers to be defined')
    }

    await act(async () => {
      handlers.onAssistantTextDelta?.({
        directive_id: 'directive-1',
        stream_id: 'directive-1:text:0',
        delta: "Let me check what's available and get",
      })
    })

    expect(screen.getByText("Let me check what's available and get")).toBeInTheDocument()

    await act(async () => {
      handlers.onSessionUpdate?.(
        {
          ...baseSession,
          status: 'idle',
        },
        {
          ...baseTranscript,
          status: 'idle',
        },
      )
    })

    expect(
      screen.queryByText("Let me check what's available and get"),
    ).not.toBeInTheDocument()
  })

  it('normalizes duplicate transcript entries before rendering', () => {
    const duplicate = sessionEntry({
      id: 'duplicate-entry',
      seq: 1,
      payload: { text: 'Only once', stream_key: 'text:0' },
    })
    mockEntries = [duplicate, duplicate]

    renderComponent()

    expect(screen.getAllByText('Only once')).toHaveLength(1)
  })

  it('renders transcript output attachments from canonical server metadata', () => {
    mockEntries = [
      sessionEntry({
        id: 'user-entry',
        kind: 'user_message',
        payload: { content: 'Please inspect this run' },
        display_text: 'Please inspect this run',
        output: {
          type: 'text',
          content: 'Please inspect this run',
          metadata: {
            entry_id: 'user-entry',
            seq: 1,
            kind: 'user_message',
            role: 'user',
            attachments: [
              {
                type: 'run',
                runId: 'run-1',
                runName: 'Baseline',
                runNumber: 1,
                status: 'failed',
                nodeCount: 4,
              },
            ],
          },
        },
      }),
    ]

    renderComponent()

    expect(screen.getByText('Baseline')).toBeInTheDocument()
    expect(screen.getByText('Please inspect this run')).toBeInTheDocument()
  })

  it('renders older paginated transcript pages before the latest page', () => {
    mockEntryPages = [
      [
        sessionEntry({
          id: 'newer-entry',
          seq: 20,
          payload: { text: 'Newer page text', stream_key: 'text:0' },
        }),
      ],
      [
        sessionEntry({
          id: 'older-entry',
          seq: 10,
          payload: { text: 'Older page text', stream_key: 'text:0' },
        }),
      ],
    ]

    const { container } = renderComponent()
    const transcriptText = container.querySelector('[data-output-scroll]')?.textContent ?? ''

    expect(transcriptText.indexOf('Older page text')).toBeLessThan(
      transcriptText.indexOf('Newer page text'),
    )
  })

  it('lets the generated snapshot replace a lossy same-id live entry', () => {
    mockLiveEntries = [sessionEntry({
      id: 'same-entry',
      seq: 10,
      kind: 'permission_request',
      display_text: 'lossy live request',
      output: {
        type: 'text',
        content: 'lossy live request',
        metadata: { entry_id: 'same-entry', seq: 10, role: 'assistant' },
      },
    })]
    mockEntries = [sessionEntry({
      id: 'same-entry',
      seq: 10,
      kind: 'permission_request',
      display_text: 'Canonical approval request',
      output: {
        type: 'agent_interaction',
        content: 'Canonical approval request',
        interaction: {
          kind: 'approval_request',
          request_id: 'approval-canonical',
          approval_kind: 'tool',
          summary: 'Canonical approval request',
          tool_name: 'athena_run_get',
          command: [],
          file_changes: [],
          ordinal: 1,
          total: 1,
        },
        metadata: { entry_id: 'same-entry', seq: 10, kind: 'permission_request' },
      },
    })]

    renderComponent()

    expect(screen.getByRole('button', { name: /Awaiting approval/ })).toBeInTheDocument()
    expect(screen.queryByText('lossy live request')).not.toBeInTheDocument()
  })

  it('renders canonical run-wake transcript entries from server display text', () => {
    mockEntries = [
      sessionEntry({
        id: 'run-wake-entry',
        kind: 'run_wake',
        payload: {
          context: 'Inspect the missing result output.',
          content: 'Inspect the missing result output.',
          summary: 'Inspect the missing result output.',
        },
        display_text: 'Inspect the missing result output.',
      }),
    ]

    renderComponent()

    expect(screen.getByText('Inspect the missing result output.')).toBeInTheDocument()
  })

  it('does not render raw kind text when server display text is absent', () => {
    mockEntries = [
      sessionEntry({
        id: 'run-wake-entry',
        kind: 'run_wake',
        payload: {
          context: 'Inspect the missing result output.',
          content: 'Inspect the missing result output.',
          summary: 'Inspect the missing result output.',
        },
        display_text: null,
      }),
    ]

    renderComponent()

    expect(screen.queryByText('run_wake')).not.toBeInTheDocument()
    expect(screen.queryByText(/missing result output/)).not.toBeInTheDocument()
  })

  it('clears stale streamed text without refetching transcript caches when the stream connects', () => {
    const { queryClient } = renderComponent()
    const invalidateSpy = vi.spyOn(queryClient, 'invalidateQueries')

    const streamMock = vi.mocked(useSessionStream)
    const handlers = streamMock.mock.calls.at(-1)?.[4]

    act(() => {
      handlers?.onAssistantTextDelta?.({
        directive_id: 'directive-1',
        stream_id: 'stream-from-old-connection',
        delta: 'stale partial response',
      })
    })
    expect(screen.getByText('stale partial response')).toBeInTheDocument()

    act(() => {
      handlers?.onConnected?.()
    })

    expect(screen.queryByText('stale partial response')).not.toBeInTheDocument()
    expect(invalidateSpy).not.toHaveBeenCalled()
  })

  it('resyncs targeted caches when the session stream requests it', () => {
    const { queryClient } = renderComponent()
    const invalidateSpy = vi.spyOn(queryClient, 'invalidateQueries')

    const streamMock = vi.mocked(useSessionStream)
    const handlers = streamMock.mock.calls.at(-1)?.[4]

    act(() => {
      handlers?.onResyncRequired?.()
    })

    expect(invalidateSpy).toHaveBeenCalledWith(
      {
        queryKey: sessionKeys.entriesInfiniteRoot('lab-1', 'session-1', 'transcript-1'),
        exact: false,
        refetchType: 'active',
      },
      { throwOnError: true },
    )
    expect(invalidateSpy).toHaveBeenCalledWith({
      queryKey: sessionKeys.sessions('lab-1'),
    })
    expect(invalidateSpy).toHaveBeenCalledWith({
      queryKey: sessionKeys.transcripts('lab-1', 'session-1'),
    })
    expect(invalidateSpy).toHaveBeenCalledWith({
      queryKey: sessionKeys.queue('lab-1', 'session-1', 'transcript-1'),
    })
  })

  it('shows the explicit new-session action when the lab has no sessions', async () => {
    const user = userEvent.setup()
    const onRequestCreateSession = vi.fn()
    mockSessions = []

    const queryClient = new QueryClient({
      defaultOptions: { queries: { retry: false } },
    })
    render(
      <QueryClientProvider client={queryClient}>
        <PanelFixture
          selectionOrder={selectionOrder}
          labId="lab-1"
          labName="Athena"
          workspaces={connectedWorkspaces}
          workspacesLoading={false}
          activeSessionId={null}
          onRequestCreateSession={onRequestCreateSession}
        />
      </QueryClientProvider>,
    )

    expect(screen.getByText('No session selected')).toBeInTheDocument()
    await user.click(screen.getByRole('button', { name: 'New session' }))
    expect(onRequestCreateSession).toHaveBeenCalledOnce()
    expect(mockCreateSession).not.toHaveBeenCalled()
  })

  it('switches the session model via slash command', async () => {
    const user = userEvent.setup()
    renderComponent()

    await user.type(screen.getByPlaceholderText('Message session...'), '/model gpt-5{enter}')

    await waitFor(() => {
      expect(mockPatchSessionTranscriptModel).toHaveBeenCalledWith({
        labId: 'lab-1',
        sessionId: 'session-1',
        transcriptId: 'transcript-1',
        idempotencyKey: expect.any(String),
        modelRouteId: 'route-gpt-5',
      })
    })
  })

  it('shows a local session message when slash-command model switching is blocked', async () => {
    const user = userEvent.setup()
    mockPatchSessionTranscriptModel.mockRejectedValueOnce(
      modelChangeError('Stop current agent work before changing the model.'),
    )
    renderComponent()

    await user.type(screen.getByPlaceholderText('Message session...'), '/model gpt-5{enter}')

    await waitFor(() => {
      expect(mockPatchSessionTranscriptModel).toHaveBeenCalledWith({
        labId: 'lab-1',
        sessionId: 'session-1',
        transcriptId: 'transcript-1',
        idempotencyKey: expect.any(String),
        modelRouteId: 'route-gpt-5',
      })
    })
    expect(
      await screen.findByText('Stop current agent work before changing the model.')
    ).toBeInTheDocument()
  })

  it('shows a local session message when picker model switching is blocked', async () => {
    const user = userEvent.setup()
    mockPatchSessionTranscriptModel.mockRejectedValueOnce(
      modelChangeError('Stop current agent work before changing the model.'),
    )
    renderComponent()

    const input = screen.getByPlaceholderText('Message session...')
    await user.click(input)
    await user.keyboard('/model{Enter}')
    await user.click(screen.getByText('GPT-5', { selector: '.command-name' }))

    await waitFor(() => {
      expect(mockPatchSessionTranscriptModel).toHaveBeenCalledWith({
        labId: 'lab-1',
        sessionId: 'session-1',
        transcriptId: 'transcript-1',
        idempotencyKey: expect.any(String),
        modelRouteId: 'route-gpt-5',
      })
    })
    expect(
      await screen.findByText('Stop current agent work before changing the model.')
    ).toBeInTheDocument()
  })

  it('keeps agent controls usable when the active model is inaccessible', async () => {
    const user = userEvent.setup()
    mockSessionModels = [{ ...mockSessionModels[0], selectable: false }, mockSessionModels[1]]
    renderComponent()

    const input = screen.getByPlaceholderText('Message session...')
    expect(input).not.toBeDisabled()
    expect(screen.getByRole('button', { name: 'New agent' })).not.toBeDisabled()
    expect(screen.getByTestId('agent-model-unavailable')).toHaveTextContent(
      'This agent model is no longer available.',
    )
    expect(screen.getByRole('button', { name: 'Agent 1' })).toBeInTheDocument()

    await user.type(input, '/model gpt-5{enter}')

    await waitFor(() => {
      expect(mockPatchSessionTranscriptModel).toHaveBeenCalledWith({
        labId: 'lab-1',
        sessionId: 'session-1',
        transcriptId: 'transcript-1',
        idempotencyKey: expect.any(String),
        modelRouteId: 'route-gpt-5',
      })
    })
  })

  it('does not mutate an Agent to a disabled route selected by command', async () => {
    const user = userEvent.setup()
    mockSessionModels = [
      mockSessionModels[0],
      {
        ...mockSessionModels[1],
        selectable: false,
        unavailable_reason: {
          code: 'credential_missing',
          short_label: 'Credential missing',
          detail: 'No credential is configured for the OpenAI connection.',
          required_action: 'configure_connection',
        },
      },
    ]
    renderComponent()

    await user.type(screen.getByPlaceholderText('Message session...'), '/model gpt-5{enter}')

    expect(mockPatchSessionTranscriptModel).not.toHaveBeenCalled()
    expect(
      await screen.findByText('No credential is configured for the OpenAI connection.'),
    ).toBeInTheDocument()
  })

  it('keeps the session slash command list minimal', async () => {
    const user = userEvent.setup()
    renderComponent()

    await user.type(screen.getByPlaceholderText('Message session...'), '/')

    expect(screen.getAllByText(/^\/\w+$/).map((label) => label.textContent)).toEqual([
      '/new', '/rename', '/clear', '/resume', '/model', '/role', '/memory',
    ])
  })

  it('scopes and clears agent memory namespaces via inline /memory multi-select selector', async () => {
    const user = userEvent.setup()
    vi.mocked(notesApi.namespaces).mockResolvedValue({ namespaces: ['evals', 'notes/shared', 'training'] })
    mockSetSessionTranscriptMemoryNamespaces.mockResolvedValue(sessionMutationStateResponse())
    renderComponent()

    await user.type(screen.getByPlaceholderText('Message session...'), '/memory{enter}')

    expect(screen.queryByRole('dialog')).not.toBeInTheDocument()
    expect(await screen.findByText('All lab memory')).toBeInTheDocument()
    expect(await screen.findByText('evals')).toBeInTheDocument()
    expect(screen.getByText('training')).toBeInTheDocument()

    await user.click(screen.getByText('evals'))
    await waitFor(() => {
      expect(mockSetSessionTranscriptMemoryNamespaces).toHaveBeenCalledWith({
        labId: 'lab-1',
        sessionId: 'session-1',
        transcriptId: 'transcript-1',
        operationId: expect.any(String),
        memoryNamespaces: ['evals'],
      })
    })
    // Inline multi-select stays open so multiple namespaces can be toggled in one pass.
    expect(screen.getByText('training')).toBeInTheDocument()
    expect(await screen.findByText('Agent memory scoped to: evals.')).toBeInTheDocument()

    await user.click(screen.getByText('All lab memory'))
    await waitFor(() => {
      expect(mockSetSessionTranscriptMemoryNamespaces).toHaveBeenLastCalledWith({
        labId: 'lab-1',
        sessionId: 'session-1',
        transcriptId: 'transcript-1',
        operationId: expect.any(String),
        memoryNamespaces: null,
      })
    })
    expect(await screen.findByText('Agent memory scope cleared (all lab memory).')).toBeInTheDocument()
  })

  it('persists successive memory selections in order, including a namespace named __all__', async () => {
    const user = userEvent.setup()
    vi.mocked(notesApi.namespaces).mockResolvedValue({ namespaces: ['__all__', 'research'] })
    const first = deferred<ReturnType<typeof sessionMutationStateResponse>>()
    mockSetSessionTranscriptMemoryNamespaces.mockReturnValueOnce(first.promise)
      .mockResolvedValue(sessionMutationStateResponse())
    renderComponent()
    await user.type(screen.getByPlaceholderText('Message session...'), '/memory{enter}')
    await user.click(await screen.findByText('__all__'))
    await user.click(screen.getByText('research'))
    expect(mockSetSessionTranscriptMemoryNamespaces).toHaveBeenCalledTimes(1)
    expect(mockSetSessionTranscriptMemoryNamespaces).toHaveBeenCalledWith(expect.objectContaining({
      memoryNamespaces: ['__all__'],
    }))
    first.resolve(sessionMutationStateResponse())
    await waitFor(() => expect(mockSetSessionTranscriptMemoryNamespaces).toHaveBeenLastCalledWith(
      expect.objectContaining({ memoryNamespaces: ['__all__', 'research'] }),
    ))
  })

  it('creates a new agent via slash command and makes it active', async () => {
    const user = userEvent.setup()
    const createdTranscript = {
      ...baseTranscript,
      id: 'transcript-2',
      ordinal: 2,
      display_name: 'Agent 2',
      created_at: '2026-03-11T00:01:00Z',
    }
    mockCreateSessionTranscript.mockImplementation(async () => {
      mockTranscriptsBySessionId = {
        'session-1': [baseTranscript, createdTranscript],
      }
      return createdTranscript
    })
    renderComponent()

    await user.type(screen.getByPlaceholderText('Message session...'), '/new{enter}')

    await waitFor(() => {
      expect(mockCreateSessionTranscript).toHaveBeenCalledWith({
        labId: 'lab-1',
        sessionId: 'session-1',
        idempotencyKey: expect.any(String),
        modelRouteId: 'route-claude-3.7',
        approvalMode: 'skip',
      })
    })
    expect(mockPostSessionMessage).not.toHaveBeenCalled()
    expect(screen.getByRole('button', { name: 'Agent 2' })).toHaveAttribute('aria-current', 'page')
  })

  it('shows no-resume feedback as a transient notice outside durable history', () => {
    vi.useFakeTimers()
    mockTranscriptsBySessionId = {
      'session-1': [
        baseTranscript,
        {
          ...baseTranscript,
          id: 'transcript-2',
          ordinal: 2,
          display_name: 'Agent 2',
          starter_preview: 'Pick up open work',
          is_open: true,
          created_at: '2026-03-11T00:01:00Z',
        },
      ],
    }
    try {
      renderComponent()

      const input = screen.getByPlaceholderText('Message session...')
      fireEvent.change(input, { target: { value: '/resume' } })
      fireEvent.keyDown(input, { key: 'Enter', code: 'Enter' })

      const notice = screen.getByTestId('session-notice')
      expect(notice).toHaveTextContent('No other agents to resume.')
      expect(notice.closest('[data-output-scroll]')).toBeNull()
      expect(mockResumeSessionTranscript).not.toHaveBeenCalled()

      act(() => {
        vi.advanceTimersByTime(5000)
      })
      expect(screen.queryByTestId('session-notice')).not.toBeInTheDocument()
    } finally {
      vi.useRealTimers()
    }
  })

  it('clears transient Agent feedback when newer durable history arrives', async () => {
    mockEntries = [sessionEntry({ id: 'entry-1', seq: 1 })]
    const result = renderComponent()
    const input = screen.getByPlaceholderText('Message session...')
    fireEvent.change(input, { target: { value: '/resume' } })
    fireEvent.keyDown(input, { key: 'Enter', code: 'Enter' })
    expect(screen.getByTestId('session-notice')).toBeInTheDocument()

    mockEntries = [
      sessionEntry({ id: 'entry-1', seq: 1 }),
      sessionEntry({
        id: 'entry-2',
        seq: 2,
        payload: { text: 'New durable reply', stream_key: 'text:1' },
        display_text: 'New durable reply',
      }),
    ]
    result.rerender(
      <QueryClientProvider client={result.queryClient}>
        <PanelFixture
          selectionOrder={selectionOrder}
          labId="lab-1"
          activeSessionId="session-1"
          labName="Athena"
          workspaces={connectedWorkspaces}
          workspacesLoading={false}
        />
      </QueryClientProvider>,
    )

    await waitFor(() => {
      expect(screen.queryByTestId('session-notice')).not.toBeInTheDocument()
    })
  })

  it('resumes a closed agent from the resume selector and switches to it', async () => {
    const user = userEvent.setup()
    const resumedTranscript = {
      ...baseTranscript,
      id: 'transcript-2',
      ordinal: 2,
      display_name: 'Agent 2',
      starter_preview: 'Closed investigation thread',
      approval_mode: 'ask' as const,
      is_open: true,
      created_at: '2026-03-11T00:01:00Z',
      ended_at: null,
    }
    mockTranscriptsBySessionId = {
      'session-1': [
        baseTranscript,
        {
          ...baseTranscript,
          id: 'transcript-2',
          ordinal: 2,
          display_name: 'Agent 2',
          starter_preview: 'Closed investigation thread',
          approval_mode: 'ask' as const,
          is_open: false,
          created_at: '2026-03-11T00:01:00Z',
          ended_at: '2026-03-11T00:02:00Z',
        },
      ],
    }
    mockResumeSessionTranscript.mockImplementation(async () => {
      mockTranscriptsBySessionId = {
        'session-1': [baseTranscript, resumedTranscript],
      }
      return resumedTranscript
    })
    renderComponent()

    await user.type(screen.getByPlaceholderText('Message session...'), '/resume{enter}')
    const resumeOption = screen.getByText('2. Closed investigation thread')
    expect(resumeOption).toBeInTheDocument()
    await user.click(resumeOption)

    await waitFor(() => {
      expect(mockResumeSessionTranscript).toHaveBeenCalledWith({
        labId: 'lab-1',
        sessionId: 'session-1',
        transcriptId: 'transcript-2',
        operationId: expect.any(String),
      })
    })
    expect(screen.getByRole('button', { name: '2. Closed investigation thread' })).toHaveAttribute('aria-current', 'page')
    expect(screen.getByText('ask')).toBeInTheDocument()
  })

  it('completes /rename on Enter before submitting and supports renaming and resetting', async () => {
    const user = userEvent.setup()
    mockRenameSessionTranscript.mockResolvedValue({
      status: 'updated',
      session: baseSession,
      agent: { ...baseTranscript, display_name: 'Sweep LR' },
    })
    renderComponent()

    const input = screen.getByPlaceholderText('Message session...')
    await user.type(input, '/ren{enter}')
    expect(mockRenameSessionTranscript).not.toHaveBeenCalled()
    expect(input).toHaveValue('rename ')

    await user.type(input, 'Sweep LR{enter}')
    await waitFor(() => {
      expect(mockRenameSessionTranscript).toHaveBeenCalledWith({
        labId: 'lab-1',
        sessionId: 'session-1',
        transcriptId: 'transcript-1',
        title: 'Sweep LR',
      })
    })
    expect(screen.getByText('Agent renamed to "Sweep LR".')).toBeInTheDocument()

    await user.type(input, '/rename reset{enter}')
    await waitFor(() => {
      expect(mockRenameSessionTranscript).toHaveBeenLastCalledWith({
        labId: 'lab-1',
        sessionId: 'session-1',
        transcriptId: 'transcript-1',
        title: null,
      })
    })
    expect(screen.getByText('Agent name reset.')).toBeInTheDocument()
  })

  it('clears the session transcript via slash command', async () => {
    const user = userEvent.setup()
    renderComponent()

    await user.type(screen.getByPlaceholderText('Message session...'), '/clear{enter}')

    await waitFor(() => {
      expect(mockClearSession).toHaveBeenCalledWith({
        labId: 'lab-1',
        sessionId: 'session-1',
        transcriptId: 'transcript-1',
        operationId: expect.any(String),
      })
    })
  })

  it('keeps the current agent visible until clear returns its durable replacement', async () => {
    const user = userEvent.setup()
    const pendingClear = deferred<SessionMutationStateResponse>()
    mockClearSession.mockImplementation(() => pendingClear.promise)

    renderComponent()

    await user.type(screen.getByPlaceholderText('Message session...'), '/clear{enter}')

    expect(mockClearSession).toHaveBeenCalledWith({
      labId: 'lab-1',
      sessionId: 'session-1',
      transcriptId: 'transcript-1',
      operationId: expect.any(String),
    })
    expect(screen.getByRole('button', { name: 'Agent 1' })).toHaveAttribute('aria-current', 'page')
    expect(screen.queryByRole('button', { name: 'Agent 2' })).not.toBeInTheDocument()
    expect(screen.queryByText(/Preparing agent/i)).not.toBeInTheDocument()

    pendingClear.resolve(sessionMutationStateResponse({
      status: 'cleared',
      session: {
        open_transcript_id: 'transcript-2',
      },
      transcript: {
        id: 'transcript-2',
        ordinal: 2,
        display_name: 'Agent 2',
        created_at: '2026-03-11T00:01:00Z',
      },
    }))

    await waitFor(() => {
      expect(screen.getByRole('button', { name: 'Agent 2' })).toHaveAttribute('aria-current', 'page')
    })
  })

  it('shows exact queued state inline on the canonical user message', () => {
    mockEntries = [
      sessionEntry({
        id: 'entry-user-1',
        kind: 'user_message',
        source_event_id: 'event-user-1',
        payload: { content: 'Queue this intentionally' },
        display_text: 'Queue this intentionally',
        output: {
          type: 'text',
          content: 'Queue this intentionally',
          metadata: {
            entry_id: 'entry-user-1',
            seq: 1,
            kind: 'user_message',
            role: 'user',
            receipt_id: 'directive-user-1',
          },
        },
      }),
    ]
    mockSessionQueue = {
      pending_count: 1,
      manual_pending_count: 1,
      auto_pending_count: 0,
      groups: [
        {
          delivery_mode: 'manual',
          kind: 'user_message',
          source_run_id: null,
          coalescing_key: null,
          count: 1,
          directive_count: 1,
          latest_summary: 'Queue this intentionally',
          oldest_created_at: '2026-03-12T00:01:00Z',
          newest_created_at: '2026-03-12T00:01:00Z',
          directives: [
            {
              directive_id: 'directive-user-1',
              kind: 'user_message',
              delivery_mode: 'manual',
              source_event_id: 'event-user-1',
              source_run_id: null,
              coalescing_key: null,
              created_at: '2026-03-12T00:01:00Z',
              preview_text: 'Queue this intentionally',
              attachments: null,
            },
          ],
        },
      ],
    }

    renderComponent()

    expect(screen.getAllByText('Queue this intentionally')).toHaveLength(1)
    expect(screen.getByText('Queued')).toBeInTheDocument()
    expect(screen.queryByText('Queued messages')).not.toBeInTheDocument()
  })

  it('creates a new agent from the header action with the selected Agent configuration', async () => {
    const user = userEvent.setup()
    const askSource = {
      ...baseTranscript,
      approval_mode: 'ask' as const,
    }
    mockTranscriptsBySessionId = {
      'session-1': [askSource],
    }
    mockCreateSessionTranscript.mockResolvedValue({
      ...askSource,
      id: 'transcript-2',
      ordinal: 2,
      display_name: 'Agent 2',
      created_at: '2026-03-11T00:01:00Z',
    })
    renderComponent()

    await user.click(screen.getByRole('button', { name: 'New agent' }))

    await waitFor(() => {
      expect(mockCreateSessionTranscript).toHaveBeenCalledWith({
        labId: 'lab-1',
        sessionId: 'session-1',
        idempotencyKey: expect.any(String),
        modelRouteId: 'route-claude-3.7',
        approvalMode: 'ask',
      })
    })
  })

  it('lets the server choose a ready default instead of inheriting an unavailable route', async () => {
    const user = userEvent.setup()
    const askSource = {
      ...baseTranscript,
      approval_mode: 'ask' as const,
    }
    mockTranscriptsBySessionId = {
      'session-1': [askSource],
    }
    mockSessionModels = [{ ...mockSessionModels[0], selectable: false }, mockSessionModels[1]]
    mockCreateSessionTranscript.mockResolvedValue({
      ...askSource,
      id: 'transcript-2',
      ordinal: 2,
      model_route_id: 'route-gpt-5',
      display_name: 'Agent 2',
      created_at: '2026-03-11T00:01:00Z',
    })
    renderComponent()

    await user.click(screen.getByRole('button', { name: 'New agent' }))

    await waitFor(() => {
      expect(mockCreateSessionTranscript).toHaveBeenCalledWith({
        labId: 'lab-1',
        sessionId: 'session-1',
        idempotencyKey: expect.any(String),
        approvalMode: 'ask',
      })
    })
  })

  it('keeps the selected transcript visible until a new Agent is durably created', async () => {
    const user = userEvent.setup()
    const pendingCreate = deferred<SessionTranscriptSummary>()
    const createdTranscript: SessionTranscriptSummary = {
      ...baseTranscript,
      id: 'transcript-2',
      ordinal: 2,
      display_name: 'Agent 2',
      created_at: '2026-03-11T00:01:00Z',
    }
    mockEntries = [sessionEntry({
      id: 'entry-existing',
      display_text: 'Existing durable history',
      output: {
        type: 'text',
        content: 'Existing durable history',
        metadata: {
          entry_id: 'entry-existing',
          seq: 1,
          kind: 'assistant_text',
          role: 'assistant',
        },
      },
    })]
    mockCreateSessionTranscript.mockImplementation(() => pendingCreate.promise)
    renderComponent()

    await user.click(screen.getByRole('button', { name: 'New agent' }))

    expect(screen.getByRole('button', { name: 'Agent 1' })).toHaveAttribute('aria-current', 'page')
    expect(screen.getByText('Existing durable history')).toBeInTheDocument()
    expect(screen.queryByRole('button', { name: 'Agent 2' })).not.toBeInTheDocument()
    expect(screen.queryByText(/Preparing agent/i)).not.toBeInTheDocument()

    mockEntries = []
    pendingCreate.resolve(createdTranscript)

    await waitFor(() => {
      expect(screen.getByRole('button', { name: 'Agent 2' })).toHaveAttribute('aria-current', 'page')
    })
  })

  describe('navigation completions', () => {
    const secondAgent = { ...baseTranscript, id: 'transcript-2', ordinal: 2, display_name: 'Agent 2' }
    const thirdAgent = { ...baseTranscript, id: 'transcript-3', ordinal: 3, display_name: 'Agent 3' }
    const navigations = ['Session', 'Session ABA', 'Agent', 'Agent ABA', 'external Agent ABA'] as const
    type Navigation = typeof navigations[number]

    beforeEach(() => {
      mockSessions = [baseSession, peerSession]
      mockTranscriptsBySessionId = {
        'session-1': [baseTranscript, secondAgent],
        'peer-session': [{ ...peerTranscript, display_name: 'Peer agent' }],
      }
    })

    async function navigate(user: ReturnType<typeof userEvent.setup>, navigation: Navigation, closing = false) {
      if (navigation.startsWith('Session')) {
        await user.click(screen.getByRole('button', { name: 'Peer Session' }))
        if (navigation.endsWith('ABA')) {
          await user.click(screen.getByRole('button', { name: 'Original Session' }))
          await user.click(screen.getByRole('button', { name: closing ? 'Agent 2' : 'Agent 1' }))
        }
      } else if (navigation.startsWith('external')) {
        await user.click(screen.getByRole('link', { name: closing ? 'Original Agent link' : 'Second Agent link' }))
        await user.click(screen.getByRole('link', { name: closing ? 'Second Agent link' : 'Original Agent link' }))
      } else {
        await user.click(screen.getByRole('button', { name: closing ? 'Agent 3' : 'Agent 2' }))
        if (navigation.endsWith('ABA')) {
          await user.click(screen.getByRole('button', { name: closing ? 'Agent 2' : 'Agent 1' }))
        }
      }
    }

    it.each(['create', 'resume'] as const)('keeps a late %s in its originating Session after navigation', async (operation) => {
      const user = userEvent.setup()
      const pending = deferred<SessionTranscriptSummary>()
      if (operation === 'resume') {
        mockTranscriptsBySessionId['session-1'].push({ ...thirdAgent, is_open: false })
        mockResumeSessionTranscript.mockReturnValue(pending.promise)
      } else {
        mockCreateSessionTranscript.mockReturnValue(pending.promise)
      }
      renderRoutedPanel()
      if (operation === 'resume') {
        await user.type(screen.getByPlaceholderText('Message session...'), '/resume{enter}')
        await user.click(screen.getByText('Agent 3'))
      } else {
        await user.click(screen.getByRole('button', { name: 'New agent' }))
      }
      await navigate(user, 'Session')
      const selected = screen.getByTestId('selected-route').textContent
      await act(async () => { pending.resolve(thirdAgent) })
      expect(screen.getByTestId('selected-route')).toHaveTextContent(selected!)
      expect(screen.queryByRole('button', { name: 'Agent 3' })).not.toBeInTheDocument()
      await user.click(screen.getByRole('button', { name: 'Original Session' }))
      expect(screen.getByRole('button', { name: 'Agent 3' })).toBeInTheDocument()
    })

    it.each(['create', 'resume'] as const)('keeps the newer selection after delayed %s and ABA navigation', async (operation) => {
      // Exercise each navigation against a fresh pending response and mounted route owner.
      for (const navigation of navigations.slice(1)) {
        const user = userEvent.setup()
        const pending = deferred<SessionTranscriptSummary>()
        mockTranscriptsBySessionId['session-1'] = [baseTranscript, secondAgent]
        if (operation === 'resume') {
          mockTranscriptsBySessionId['session-1'].push({ ...thirdAgent, is_open: false })
          mockResumeSessionTranscript.mockReturnValue(pending.promise)
        } else {
          mockCreateSessionTranscript.mockReturnValue(pending.promise)
        }
        const view = renderRoutedPanel()
        if (operation === 'resume') {
          await user.type(screen.getByPlaceholderText('Message session...'), '/resume{enter}')
          await user.click(screen.getByText('Agent 3'))
        } else {
          await user.click(screen.getByRole('button', { name: 'New agent' }))
        }
        await navigate(user, navigation)
        const selected = screen.getByTestId('selected-route').textContent
        await act(async () => { pending.resolve(thirdAgent) })
        expect(screen.getByTestId('selected-route').textContent, navigation).toBe(selected)
        expect(screen.getByRole('button', { name: 'Agent 3' })).not.toHaveAttribute('aria-current', 'page')
        view.unmount()
      }
    })

    it.each(navigations)('restores the failed-close resource without changing the selection after %s navigation', async (navigation) => {
      const user = userEvent.setup()
      const pending = deferred<SessionMutationStateResponse>()
      mockTranscriptsBySessionId['session-1'].push(thirdAgent)
      mockCloseSessionTranscript.mockReturnValue(pending.promise)
      renderRoutedPanel()
      await user.click(screen.getByRole('button', { name: 'Close Agent 1' }))
      expect(screen.getByRole('button', { name: 'Agent 2' })).toHaveAttribute('aria-current', 'page')
      expect(screen.queryByRole('button', { name: 'Agent 1' })).not.toBeInTheDocument()
      await navigate(user, navigation, true)
      const selected = screen.getByTestId('selected-route').textContent
      await act(async () => { pending.reject(new Error('Close failed')) })
      expect(screen.getByTestId('selected-route').textContent).toBe(selected)
      if (navigation === 'Session') {
        await user.click(screen.getByRole('button', { name: 'Original Session' }))
      }
      expect(screen.getByRole('button', { name: 'Agent 1' })).toBeInTheDocument()
    })

    it('restores the selected Agent after failed close when the optimistic route is still current', async () => {
      const user = userEvent.setup()
      const pending = deferred<SessionMutationStateResponse>()
      mockCloseSessionTranscript.mockReturnValue(pending.promise)
      renderRoutedPanel()
      await user.click(screen.getByRole('button', { name: 'Close Agent 1' }))
      expect(screen.getByTestId('selected-route')).toHaveTextContent('session-1:transcript-2')
      await act(async () => { pending.reject(new Error('Close failed')) })
      expect(screen.getByTestId('selected-route')).toHaveTextContent('session-1:transcript-1')
      expect(screen.getByRole('button', { name: 'Agent 1' })).toHaveAttribute('aria-current', 'page')
    })

    it('captures close intent before waiting for a permission-mode write', async () => {
      const user = userEvent.setup()
      const pendingModeChange = deferred<SessionMutationStateResponse>()
      const pendingClose = deferred<SessionMutationStateResponse>()
      mockSetSessionTranscriptApprovalMode.mockReturnValue(pendingModeChange.promise)
      mockCloseSessionTranscript.mockReturnValue(pendingClose.promise)
      renderRoutedPanel()
      await user.click(screen.getByPlaceholderText('Message session...'))
      await user.keyboard('{Shift>}{Tab}{/Shift}')
      await user.click(screen.getByRole('button', { name: 'Close Agent 1' }))
      expect(mockCloseSessionTranscript).not.toHaveBeenCalled()
      await navigate(user, 'Session')
      const selected = screen.getByTestId('selected-route').textContent
      await act(async () => {
        pendingModeChange.resolve(sessionMutationStateResponse({ transcript: { approval_mode: 'ask' } }))
      })
      expect(mockCloseSessionTranscript).toHaveBeenCalledWith(expect.objectContaining({ sessionId: 'session-1' }))
      expect(screen.getByTestId('selected-route').textContent).toBe(selected)
      await act(async () => { pendingClose.reject(new Error('Close failed')) })
      expect(screen.getByTestId('selected-route').textContent).toBe(selected)
    })

    it('retains the original send intent across a delayed closed-Agent retry', async () => {
      const user = userEvent.setup()
      const post = deferred<SessionMessageReceipt>()
      const creation = deferred<SessionTranscriptSummary>()
      mockPostSessionMessage.mockReturnValueOnce(post.promise).mockResolvedValueOnce(sessionMessageReceipt({ agent_id: thirdAgent.id }))
      mockCreateSessionTranscript.mockReturnValue(creation.promise)
      renderRoutedPanel()
      await user.type(screen.getByPlaceholderText('Message session...'), 'Continue this work{enter}')
      await navigate(user, 'Agent ABA')
      await act(async () => { post.reject(closedAgentError()) })
      expect(mockCreateSessionTranscript).toHaveBeenCalled()
      await act(async () => { creation.resolve(thirdAgent) })
      expect(mockPostSessionMessage).toHaveBeenLastCalledWith(expect.objectContaining({ transcriptId: thirdAgent.id }))
      expect(screen.getByTestId('selected-route')).toHaveTextContent('session-1:transcript-1')
      expect(screen.getByRole('button', { name: 'Agent 3' })).not.toHaveAttribute('aria-current', 'page')
    })
  })

  it('normalizes a stale controlled transcript id to the current open agent', async () => {
    const onActiveTranscriptChange = vi.fn()
    mockTranscriptsBySessionId = {
      'session-1': [
        { ...baseTranscript, is_open: false, ended_at: '2026-03-11T00:02:00Z' },
        {
          ...baseTranscript,
          id: 'transcript-2',
          ordinal: 2,
          display_name: 'Agent 2',
          created_at: '2026-03-11T00:01:00Z',
        },
      ],
    }

    function ControlledPanel() {
      const [activeTranscriptId, setActiveTranscriptId] = useState<string | null>('transcript-1')
      return (
        <SessionPanel
          selectionOrder={selectionOrder}
          labId="lab-1"
          labName="Athena"
          workspaces={connectedWorkspaces}
          workspacesLoading={false}
          activeSessionId="session-1"
          activeTranscriptId={activeTranscriptId}
          onActiveTranscriptChange={(transcriptId) => {
            onActiveTranscriptChange(transcriptId)
            setActiveTranscriptId(transcriptId)
          }}
        />
      )
    }

    const queryClient = new QueryClient({
      defaultOptions: { queries: { retry: false } },
    })
    render(
      <QueryClientProvider client={queryClient}>
        <ControlledPanel />
      </QueryClientProvider>,
    )

    await waitFor(() => {
      expect(onActiveTranscriptChange).toHaveBeenCalledWith('transcript-2')
    })
    expect(screen.getByRole('button', { name: 'Agent 2' })).toHaveAttribute('aria-current', 'page')
  })

  it('hydrates an exact linked session and agent as read-only without adding them to collection data', async () => {
    const linkedSession: SessionSummary = {
      ...baseSession,
      id: 'linked-session',
      title: 'Linked session',
      open_transcript_id: 'linked-agent',
    }
    const linkedTranscript: SessionTranscriptSummary = {
      ...baseTranscript,
      id: 'linked-agent',
      session_id: linkedSession.id,
      display_name: 'Linked agent',
      can_interact: false,
      active_runtime: {
        turn_id: 'linked-turn',
        turn_index: 1,
        turn_phase: 'waiting_approval',
        active_tool_calls: [],
        active_tool_call_count: 0,
        active_pending_request: {
          request_id: 'linked-request',
          kind: 'permission_request',
          state: 'pending',
          ordinal: 1,
          total: 1,
          question: null,
          permission: {
            request_id: 'linked-request',
            kind: 'command',
            summary: 'Approve linked command?',
            command: ['git', 'status'],
          },
        },
      },
    }
    mockExactSessionsById[linkedSession.id] = linkedSession
    mockExactTranscriptsById[linkedTranscript.id] = linkedTranscript
    mockEntries = [
      sessionEntry({
        id: 'linked-output',
        transcript_id: linkedTranscript.id,
        display_text: 'Controller-authored result',
      }),
      sessionEntry({
        id: 'linked-request-entry',
        transcript_id: linkedTranscript.id,
        seq: 2,
        kind: 'permission_request',
        display_text: 'Approve linked command?',
        output: {
          type: 'agent_interaction',
          content: 'Approve linked command?',
          interaction: {
            kind: 'approval_request',
            request_id: 'linked-request',
            approval_kind: 'command',
            summary: 'Approve linked command?',
            command: ['git', 'status'],
            file_changes: [],
            ordinal: 1,
            total: 1,
          },
          metadata: {
            entry_id: 'linked-request-entry',
            seq: 2,
            kind: 'permission_request',
          },
        },
      }),
    ]
    const onActiveTranscriptChange = vi.fn()

    renderComponent({
      activeSessionId: linkedSession.id,
      activeTranscriptId: linkedTranscript.id,
      onActiveTranscriptChange,
    })

    expect(await screen.findByRole('button', { name: 'Linked agent' })).toHaveAttribute(
      'aria-current',
      'page',
    )
    expect(screen.getByLabelText('Linked session, read only')).toBeInTheDocument()
    expect(screen.getByText('Controller-authored result')).toBeInTheDocument()
    expect(screen.getByText('Approve linked command?')).toBeInTheDocument()
    expect(screen.queryByRole('button', { name: 'Accept (y)' })).not.toBeInTheDocument()
    expect(screen.queryByRole('button', { name: 'Reject (n)' })).not.toBeInTheDocument()
    expect(screen.queryByRole('button', { name: 'New agent' })).not.toBeInTheDocument()
    expect(screen.queryByRole('button', { name: 'Close Linked agent' })).not.toBeInTheDocument()
    expect(screen.queryByRole('button', { name: /Copy Agent ID/ })).not.toBeInTheDocument()
    expect(screen.queryByPlaceholderText('Message session...')).not.toBeInTheDocument()
    expect(mockSessions).toEqual([baseSession])
    expect(mockTranscriptsBySessionId[linkedSession.id]).toBeUndefined()
    expect(onActiveTranscriptChange).not.toHaveBeenCalled()
  })

  it('shows Agent history loading while a contextual Agent summary hydrates', () => {
    const linkedSession: SessionSummary = {
      ...baseSession,
      id: 'linked-session',
      title: 'Controller session',
      open_transcript_id: 'linked-agent',
    }
    mockSessions = [baseSession, linkedSession]
    mockExactTranscriptLoading = true
    mockRunNodeSessionsData = {
      sessions: [{
        id: linkedSession.id,
        title: linkedSession.title,
        created_at: linkedSession.created_at,
        last_activity: linkedSession.last_activity,
        agent_count: 1,
        agents: [{
          id: 'linked-agent',
          ordinal: 1,
          display_name: 'Linked agent',
          starter_preview: 'Controller directive',
          is_open: true,
          created_at: '2026-03-11T00:01:00Z',
        }],
      }],
    }

    renderComponent({
      activeSessionId: linkedSession.id,
      activeTranscriptId: 'linked-agent',
      linkedSessionContext: {
        runId: 'run-1',
        nodeId: 'node-1',
        sessionId: linkedSession.id,
      },
    })

    expect(screen.getByRole('button', { name: 'Linked agent' })).toHaveAttribute('aria-current', 'page')
    expect(screen.getByRole('status', { name: 'Loading agent messages' })).toBeInTheDocument()
    expect(screen.queryByText('What would you like to cook?')).not.toBeInTheDocument()
  })

  it('preserves a contextual agent selection while its polled snapshot is unavailable', () => {
    const linkedSession: SessionSummary = {
      ...baseSession,
      id: 'linked-session',
      title: 'Controller session',
      open_transcript_id: 'linked-agent',
    }
    mockSessions = [baseSession, linkedSession]
    mockRunNodeSessionsData = undefined
    mockRunNodeSessionsLoading = false
    const onActiveTranscriptChange = vi.fn()

    renderComponent({
      activeSessionId: linkedSession.id,
      activeTranscriptId: 'linked-agent',
      onActiveTranscriptChange,
      linkedSessionContext: {
        runId: 'run-1',
        nodeId: 'node-1',
        sessionId: linkedSession.id,
      },
    })

    expect(screen.getByLabelText('Linked session, read only')).toBeInTheDocument()
    expect(onActiveTranscriptChange).not.toHaveBeenCalled()
  })

  it('shows every contextual run agent as a read-only tab and keeps the exact agent selected', async () => {
    const user = userEvent.setup()
    const linkedSession: SessionSummary = {
      ...baseSession,
      id: 'linked-session',
      title: 'Controller session',
      open_transcript_id: 'linked-agent-1',
    }
    const selectedTranscript: SessionTranscriptSummary = {
      ...baseTranscript,
      id: 'linked-agent-2',
      session_id: linkedSession.id,
      ordinal: 2,
      display_name: 'Closed result',
      is_open: false,
      ended_at: '2026-03-11T00:02:00Z',
    }
    mockSessions = [baseSession, linkedSession]
    mockTranscriptsBySessionId[linkedSession.id] = [{
      ...baseTranscript,
      id: 'ordinary-agent-that-must-not-leak',
      session_id: linkedSession.id,
      display_name: 'Ordinary collection agent',
    }]
    mockExactTranscriptsById[selectedTranscript.id] = selectedTranscript
    mockRunNodeSessionsData = {
      sessions: [{
        id: linkedSession.id,
        title: linkedSession.title,
        created_at: linkedSession.created_at,
        last_activity: linkedSession.last_activity,
        agent_count: 2,
        agents: [
          {
            id: 'linked-agent-1',
            ordinal: 1,
            display_name: 'Running work',
            starter_preview: 'First controller directive',
            is_open: true,
            created_at: '2026-03-11T00:00:00Z',
          },
          {
            id: selectedTranscript.id,
            ordinal: 2,
            display_name: selectedTranscript.display_name,
            starter_preview: 'Second controller directive',
            is_open: false,
            created_at: '2026-03-11T00:01:00Z',
          },
        ],
      }],
    }
    const onActiveTranscriptChange = vi.fn()
    const onInitialDirectiveConsumed = vi.fn()

    renderComponent({
      activeSessionId: linkedSession.id,
      activeTranscriptId: selectedTranscript.id,
      onActiveTranscriptChange,
      linkedSessionContext: {
        runId: 'run-1',
        nodeId: 'node-1',
        sessionId: linkedSession.id,
      },
      initialDirective: 'Do not send this inherited directive',
      onInitialDirectiveConsumed,
    })

    expect(await screen.findByRole('button', { name: 'Running work' })).toBeInTheDocument()
    expect(screen.getByRole('button', { name: 'Closed result' })).toHaveAttribute(
      'aria-current',
      'page',
    )
    expect(screen.queryByRole('button', { name: 'Ordinary collection agent' })).not.toBeInTheDocument()
    expect(screen.getByLabelText('Linked session, read only')).toBeInTheDocument()
    expect(screen.queryByPlaceholderText('Message session...')).not.toBeInTheDocument()
    await waitFor(() => expect(onInitialDirectiveConsumed).toHaveBeenCalledOnce())
    expect(mockPostSessionMessage).not.toHaveBeenCalled()

    await user.click(screen.getByRole('button', { name: 'Running work' }))
    expect(onActiveTranscriptChange).toHaveBeenCalledWith('linked-agent-1')
  })

  it('shows the interactive composer for an owner viewing a Run-linked or unlisted Session when can_interact is true', async () => {
    const linkedSession: SessionSummary = {
      ...baseSession,
      id: 'linked-owner-session',
      title: 'Controller session',
      open_transcript_id: 'linked-owner-agent',
      can_use_session: true,
    }
    const ownerTranscript: SessionTranscriptSummary = {
      ...baseTranscript,
      id: 'linked-owner-agent',
      session_id: linkedSession.id,
      display_name: 'Owner controller agent',
      is_open: true,
      can_interact: true,
    }
    mockSessions = [baseSession]
    mockExactSessionsById[linkedSession.id] = linkedSession
    mockExactTranscriptsById[ownerTranscript.id] = ownerTranscript
    mockRunNodeSessionsData = {
      sessions: [{
        id: linkedSession.id,
        title: linkedSession.title,
        created_at: linkedSession.created_at,
        last_activity: linkedSession.last_activity,
        agent_count: 1,
        agents: [{
          id: ownerTranscript.id,
          ordinal: 1,
          display_name: ownerTranscript.display_name,
          starter_preview: '',
          is_open: true,
          created_at: ownerTranscript.created_at,
        }],
      }],
    }

    renderComponent({
      activeSessionId: linkedSession.id,
      activeTranscriptId: ownerTranscript.id,
      linkedSessionContext: {
        runId: 'run-1',
        nodeId: 'node-1',
        sessionId: linkedSession.id,
      },
    })

    expect(await screen.findByPlaceholderText('Message session...')).toBeInTheDocument()
    expect(screen.queryByLabelText('Linked session, read only')).not.toBeInTheDocument()
  })

  it('keeps the Session locked read-only when the server projects can_interact as false', async () => {
    const linkedSession: SessionSummary = {
      ...baseSession,
      id: 'linked-viewer-session',
      title: 'Peer controller session',
      open_transcript_id: 'linked-viewer-agent',
      can_use_session: true,
    }
    const peerTranscript: SessionTranscriptSummary = {
      ...baseTranscript,
      id: 'linked-viewer-agent',
      session_id: linkedSession.id,
      display_name: 'Peer controller agent',
      is_open: true,
      can_interact: false,
    }
    mockSessions = [baseSession]
    mockExactSessionsById[linkedSession.id] = linkedSession
    mockExactTranscriptsById[peerTranscript.id] = peerTranscript
    mockRunNodeSessionsData = {
      sessions: [{
        id: linkedSession.id,
        title: linkedSession.title,
        created_at: linkedSession.created_at,
        last_activity: linkedSession.last_activity,
        agent_count: 1,
        agents: [{
          id: peerTranscript.id,
          ordinal: 1,
          display_name: peerTranscript.display_name,
          starter_preview: '',
          is_open: true,
          created_at: peerTranscript.created_at,
        }],
      }],
    }

    renderComponent({
      activeSessionId: linkedSession.id,
      activeTranscriptId: peerTranscript.id,
      linkedSessionContext: {
        runId: 'run-1',
        nodeId: 'node-1',
        sessionId: linkedSession.id,
      },
    })

    expect(await screen.findByLabelText('Linked session, read only')).toBeInTheDocument()
    expect(screen.queryByPlaceholderText('Message session...')).not.toBeInTheDocument()
  })

  it('defaults a contextual Session link to its newest agent', async () => {
    const linkedSession: SessionSummary = {
      ...baseSession,
      id: 'linked-session',
      title: 'Controller session',
      open_transcript_id: 'linked-agent-1',
    }
    mockSessions = [baseSession, linkedSession]
    mockRunNodeSessionsData = {
      sessions: [{
        id: linkedSession.id,
        title: linkedSession.title,
        created_at: linkedSession.created_at,
        last_activity: linkedSession.last_activity,
        agent_count: 2,
        agents: [
          {
            id: 'linked-agent-1',
            ordinal: 1,
            display_name: 'First agent',
            starter_preview: '',
            is_open: true,
            created_at: '2026-03-11T00:00:00Z',
          },
          {
            id: 'linked-agent-2',
            ordinal: 2,
            display_name: 'Newest agent',
            starter_preview: '',
            is_open: false,
            created_at: '2026-03-11T00:01:00Z',
          },
        ],
      }],
    }
    const onActiveTranscriptChange = vi.fn()

    renderComponent({
      activeSessionId: linkedSession.id,
      activeTranscriptId: null,
      onActiveTranscriptChange,
      linkedSessionContext: {
        runId: 'run-1',
        nodeId: 'node-1',
        sessionId: linkedSession.id,
      },
    })

    expect(await screen.findByRole('button', { name: 'First agent' })).toBeInTheDocument()
    expect(screen.getByRole('button', { name: 'Newest agent' })).toBeInTheDocument()
    await waitFor(() => {
      expect(onActiveTranscriptChange).toHaveBeenCalledWith('linked-agent-2')
    })
  })

  it('preserves an exact linked agent selection while the Session and Agent hydrate', async () => {
    const linkedSession: SessionSummary = {
      ...baseSession,
      id: 'linked-session',
      title: 'Linked session',
      open_transcript_id: 'linked-agent',
    }
    const linkedTranscript: SessionTranscriptSummary = {
      ...baseTranscript,
      id: 'linked-agent',
      session_id: linkedSession.id,
      display_name: 'Linked agent',
      can_interact: false,
    }
    const onActiveTranscriptChange = vi.fn()
    mockExactSessionLoading = true
    mockExactTranscriptLoading = true

    const queryClient = new QueryClient({
      defaultOptions: { queries: { retry: false } },
    })
    const panel = () => (
      <QueryClientProvider client={queryClient}>
        <SessionPanel
          selectionOrder={selectionOrder}
          labId="lab-1"
          labName="Athena"
          workspaces={connectedWorkspaces}
          workspacesLoading={false}
          activeSessionId={linkedSession.id}
          activeTranscriptId={linkedTranscript.id}
          onActiveTranscriptChange={onActiveTranscriptChange}
        />
      </QueryClientProvider>
    )
    const { rerender } = render(panel())

    expect(screen.getByRole('status', { name: 'Loading sessions' })).toBeInTheDocument()
    expect(screen.queryByRole('button', { name: 'New agent' })).not.toBeInTheDocument()
    expect(onActiveTranscriptChange).not.toHaveBeenCalled()

    mockExactSessionsById[linkedSession.id] = linkedSession
    mockExactSessionLoading = false
    rerender(panel())

    expect(screen.queryByRole('button', { name: 'Linked agent' })).not.toBeInTheDocument()
    expect(onActiveTranscriptChange).not.toHaveBeenCalled()

    mockExactTranscriptsById[linkedTranscript.id] = linkedTranscript
    mockExactTranscriptLoading = false
    rerender(panel())

    expect(await screen.findByRole('button', { name: 'Linked agent' })).toHaveAttribute(
      'aria-current',
      'page',
    )
    expect(screen.getByLabelText('Linked session, read only')).toBeInTheDocument()
    expect(screen.queryByPlaceholderText('Message session...')).not.toBeInTheDocument()
    expect(onActiveTranscriptChange).not.toHaveBeenCalled()
  })

  it('does not rewrite a denied or mismatched exact agent to a visible fallback', async () => {
    const onActiveTranscriptChange = vi.fn()

    renderComponent({
      activeSessionId: baseSession.id,
      activeTranscriptId: 'missing-linked-agent',
      onActiveTranscriptChange,
    })

    expect(await screen.findByRole('button', { name: baseTranscript.display_name })).not
      .toHaveAttribute('aria-current')
    expect(onActiveTranscriptChange).not.toHaveBeenCalled()
  })

  it('keeps a newly-created controlled agent selected while transcripts refresh', async () => {
    const user = userEvent.setup()
    const onActiveTranscriptChange = vi.fn()
    mockCreateSessionTranscript.mockResolvedValue({
      ...baseTranscript,
      id: 'transcript-2',
      ordinal: 2,
      display_name: 'Agent 2',
      created_at: '2026-03-11T00:01:00Z',
    })

    function ControlledPanel() {
      const [activeTranscriptId, setActiveTranscriptId] = useState<string | null>('transcript-1')
      return (
        <SessionPanel
          selectionOrder={selectionOrder}
          labId="lab-1"
          labName="Athena"
          workspaces={connectedWorkspaces}
          workspacesLoading={false}
          activeSessionId="session-1"
          activeTranscriptId={activeTranscriptId}
          onActiveTranscriptChange={(transcriptId) => {
            onActiveTranscriptChange(transcriptId)
            setActiveTranscriptId(transcriptId)
          }}
        />
      )
    }

    const queryClient = new QueryClient({
      defaultOptions: { queries: { retry: false } },
    })
    render(
      <QueryClientProvider client={queryClient}>
        <ControlledPanel />
      </QueryClientProvider>,
    )

    await user.click(screen.getByRole('button', { name: 'New agent' }))

    await waitFor(() => {
      expect(onActiveTranscriptChange).toHaveBeenCalledWith('transcript-2')
    })
    expect(onActiveTranscriptChange).not.toHaveBeenLastCalledWith('transcript-1')
  })
})
