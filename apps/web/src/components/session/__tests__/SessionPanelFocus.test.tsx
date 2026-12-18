import { createSelectionOrder, type SelectionOrder } from '@/pages/lab/selectionOrder'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { render, screen, waitFor } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { useState } from 'react'
import { QueryClient, QueryClientProvider } from '@tanstack/react-query'

import SessionPanel from '../SessionPanel'
import type { SessionSummary, SessionTranscriptSummary, Workspace } from '@/types'

const baseSession: SessionSummary = {
  id: 'session-1',
  title: 'Session',
  created_by_user_id: 'user-1',
  status: 'idle',
  authoring_compute_pool_id: null,
  authoring_pool_version: 0,
  pending_directive_count: 0,
  model_route_id: 'route-claude-3.7',
  open_transcript_id: 'transcript-1',
  active_runtime: null,
  created_at: '2026-03-14T00:00:00Z',
  last_activity: '2026-03-14T00:00:00Z',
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
  created_at: '2026-03-14T00:00:00Z',
  ended_at: null,
}

let focusCalls: Array<{ element: HTMLElement; options?: FocusOptions }> = []
let mockPostSessionMessagePending = false
const workspaces: Workspace[] = []
const mockNavigate = vi.fn()

vi.mock('react-router-dom', async () => {
  const actual = await vi.importActual<typeof import('react-router-dom')>('react-router-dom')
  return {
    ...actual,
    useNavigate: () => mockNavigate,
  }
})

vi.mock('@/api/hooks', () => ({
  useSessions: () => ({ data: [baseSession], isLoading: false }),
  useSession: () => ({ data: undefined, isLoading: false }),
  useLab: () => ({ data: { team_id: 'team-1' } }),
  useCurrentUser: () => ({ data: { selected_team_id: 'team-1' } }),
  useLabModelRoutes: () => ({
    data: {
      routes: [{
        id: 'route-claude-3.7',
        model: { id: 'claude-3.7', name: 'claude-3.7', label: 'Claude 3.7', description: null },
        connection: { id: 'connection-anthropic', name: 'Athena Anthropic', scope: 'installation' },
        display_label: 'Claude 3.7',
        selectable: true,
        unavailable_reason: null,
      }],
      default_route_id: 'route-claude-3.7',
      effective_default_route_id: 'route-claude-3.7',
    },
    dataUpdatedAt: 1,
    isLoading: false,
    isFetching: false,
    error: null,
    refetch: vi.fn(),
  }),
  useMyTeams: () => ({
    data: [{
      id: 'team-1',
      is_selected: true,
      role: 'admin',
      capabilities: { can_manage_model_connections: true },
    }],
  }),
  useSelectTeam: () => ({ mutateAsync: vi.fn(), isPending: false }),
  useCreateSession: () => ({ mutateAsync: vi.fn(), isPending: false }),
  useCreateSessionTranscript: () => ({ mutateAsync: vi.fn(), isPending: false }),
  useResumeSessionTranscript: () => ({ mutateAsync: vi.fn(), isPending: false }),
  useCloseSessionTranscript: () => ({ mutateAsync: vi.fn(), isPending: false }),
  useClearSession: () => ({ mutateAsync: vi.fn(), isPending: false }),
  usePatchSessionTranscriptModel: () => ({ mutateAsync: vi.fn(), isPending: false }),
  useRenameSessionTranscript: () => ({ mutateAsync: vi.fn(), isPending: false }),
  useSetSessionTranscriptApprovalMode: () => ({ mutateAsync: vi.fn(), isPending: false }),
  useSetSessionTranscriptMemoryNamespaces: () => ({ mutateAsync: vi.fn(), isPending: false }),
  useSessionTranscripts: () => ({ data: [baseTranscript], isLoading: false }),
  useSessionTranscript: () => ({ data: undefined, isLoading: false }),
  useRunNodeSessions: () => ({ data: undefined, isLoading: false }),
  useSessionEntriesInfinite: () => ({
    data: {
      pages: [{ entries: [], nextPageToken: null, streamCursor: 'snapshot-cursor' }],
      pageParams: [undefined],
    },
    liveEntries: [],
    streamCursor: 'snapshot-cursor',
    isLoading: false,
    fetchNextPage: vi.fn(),
    hasNextPage: false,
    isFetchingNextPage: false,
  }),
  usePostSessionMessage: () => ({
    mutateAsync: vi.fn(),
    isPending: mockPostSessionMessagePending,
  }),
  useRespondToSessionPermissionRequest: () => ({ mutateAsync: vi.fn(), isPending: false }),
  useRespondToSessionUserInputRequest: () => ({ mutateAsync: vi.fn(), isPending: false }),
  useStopSessionTranscript: () => ({ mutateAsync: vi.fn(), isPending: false }),
  useSessionQueue: () => ({
    data: {
      pending_count: 0,
      manual_pending_count: 0,
      auto_pending_count: 0,
      groups: [],
    },
    isLoading: false,
  }),
}))

vi.mock('../useSessionStream', () => ({
  useSessionStream: vi.fn(),
}))

vi.mock('../useSessionSignals', () => ({
  maxSessionEntrySeq: () => 0,
  useSessionSignals: vi.fn(() => ({
    armSessionRunNavigation: vi.fn(),
  })),
}))

function PanelFixture({ selectionOrder }: { selectionOrder: SelectionOrder }) {
  const [activeTranscriptId, setActiveTranscriptId] = useState<string | null>(null)
  return <SessionPanel
    selectionOrder={selectionOrder}
    labId="lab-1"
    labName="Athena"
    workspaces={workspaces}
    workspacesLoading={false}
    activeSessionId={baseSession.id}
    activeTranscriptId={activeTranscriptId}
    onActiveTranscriptChange={setActiveTranscriptId}
  />
}

function renderComponent() {
  const selectionOrder = createSelectionOrder()
  const queryClient = new QueryClient({
    defaultOptions: { queries: { retry: false } },
  })
  const panel = () => (
    <QueryClientProvider client={queryClient}>
      <PanelFixture selectionOrder={selectionOrder} />
    </QueryClientProvider>
  )
  const result = render(panel())

  return {
    ...result,
    rerenderComponent: () => result.rerender(panel()),
  }
}

describe('SessionPanel focus behavior', () => {
  beforeEach(() => {
    focusCalls = []
    mockPostSessionMessagePending = false
    const originalFocus = HTMLElement.prototype.focus
    vi.spyOn(HTMLElement.prototype, 'focus').mockImplementation(function mockFocus(
      this: HTMLElement,
      options?: FocusOptions,
    ) {
      focusCalls.push({ element: this, options })
      return originalFocus.call(this, options)
    })
  })

  afterEach(() => {
    vi.restoreAllMocks()
  })

  it('focuses the session composer without requesting scroll on mount', async () => {
    renderComponent()

    const textarea = screen.getByPlaceholderText('Message session...')

    await waitFor(() => {
      const textareaFocusCalls = focusCalls.filter((call) => call.element === textarea)
      expect(textareaFocusCalls.some((call) => call.options?.preventScroll === true)).toBe(true)
    })
  })

  it('keeps the session composer ready for typing after initialization', async () => {
    renderComponent()

    const textarea = screen.getByPlaceholderText('Message session...')

    await waitFor(() => {
      expect(textarea).toHaveFocus()
    })
  })

  it('keeps the next keystroke in the composer while a sent message awaits acknowledgement', async () => {
    const user = userEvent.setup()
    const { rerenderComponent } = renderComponent()

    const textarea = screen.getByPlaceholderText('Message session...')

    await waitFor(() => {
      expect(textarea).toHaveFocus()
    })

    mockPostSessionMessagePending = true
    rerenderComponent()

    expect(textarea).not.toBeDisabled()
    expect(textarea).toHaveFocus()

    await user.keyboard('n')

    expect(textarea).toHaveValue('n')
  })
})
