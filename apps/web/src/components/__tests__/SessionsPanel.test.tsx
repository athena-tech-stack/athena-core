import { beforeEach, describe, expect, it, vi } from 'vitest'
import { render, screen, waitFor } from '@testing-library/react'
import userEvent from '@testing-library/user-event'

import { SessionsPanel } from '../SessionsPanel'
import type { SessionSummary } from '@/types'

const mockDeleteSession = vi.fn()
const mockDeletePreview = {
  session_id: 'session-1',
  archived_session: true,
  can_archive_now: true,
}

vi.mock('@/api/hooks', () => ({
  useDeleteSession: () => ({ mutateAsync: mockDeleteSession, isPending: false }),
  useSessionDeletePreview: () => ({
    data: mockDeletePreview,
    isLoading: false,
    error: null,
  }),
}))

function session(id: string, title: string): SessionSummary {
  return {
    id,
    title,
    created_by_user_id: 'user-1',
    status: 'idle',
    authoring_compute_pool_id: null,
    authoring_pool_version: 0,
    pending_directive_count: 0,
    open_transcript_id: null,
    active_runtime: null,
    created_at: '2026-07-25T00:00:00Z',
    last_activity: '2026-07-25T00:00:00Z',
  } as SessionSummary
}

describe('SessionsPanel', () => {
  beforeEach(() => {
    vi.clearAllMocks()
    mockDeletePreview.can_archive_now = true
  })

  it('renders every peer session in API order, including sessions with no attachments', () => {
    const secondSession = session('session-2', 'Second')
    render(
      <SessionsPanel
        sessions={[
          secondSession,
          session('session-1', 'First'),
        ]}
        activeSession={secondSession}
      />,
    )

    const tiles = screen.getAllByRole('button', { name: /session (Second|First)$/ })
    expect(tiles.map((tile) => tile.textContent)).toEqual(['Second', 'First'])
    expect(tiles[0]).toHaveAttribute('aria-pressed', 'true')
    expect(tiles[1]).toHaveAttribute('aria-pressed', 'false')
  })

  it('selects a different session and treats the active tile as a no-op', async () => {
    const user = userEvent.setup()
    const onSelectSession = vi.fn()
    const firstSession = session('session-1', 'First')
    render(
      <SessionsPanel
        sessions={[
          firstSession,
          session('session-2', 'Second'),
        ]}
        activeSession={firstSession}
        onSelectSession={onSelectSession}
      />,
    )

    await user.click(screen.getByRole('button', { name: 'Selected session First' }))
    expect(onSelectSession).not.toHaveBeenCalled()

    await user.click(screen.getByRole('button', { name: 'Select session Second' }))
    expect(onSelectSession).toHaveBeenCalledWith('session-2')
  })

  it('shows only the create tile when the lab has no sessions', async () => {
    const user = userEvent.setup()
    const onCreateSession = vi.fn()
    render(
      <SessionsPanel
        sessions={[]}
        activeSession={null}
        canManageSessions
        onCreateSession={onCreateSession}
      />,
    )

    expect(screen.queryByRole('button', { name: /Select.*session/ })).not.toBeInTheDocument()
    await user.click(screen.getByRole('button', { name: 'New session' }))
    expect(onCreateSession).toHaveBeenCalledTimes(1)
  })

  it('prepends an exact linked active session and keeps listed sessions in API order', () => {
    const linkedSession = session('linked-session', 'Linked session')
    render(
      <SessionsPanel
        sessions={[
          session('session-2', 'Second'),
          session('session-1', 'First'),
        ]}
        activeSession={linkedSession}
        labId="lab-1"
        canManageSessions
      />,
    )

    const tiles = screen.getAllByRole('button', { name: /^(Selected|Select) session/ })
    expect(tiles.map((tile) => tile.getAttribute('aria-label'))).toEqual([
      'Selected session Linked session',
      'Select session Second',
      'Select session First',
    ])
    expect(screen.getByText('LINKED')).toBeInTheDocument()
    expect(screen.queryByRole('button', { name: 'Delete session Linked session' }))
      .not.toBeInTheDocument()
    expect(screen.getByRole('button', { name: 'Delete session Second' })).toBeInTheDocument()
  })

  it('does not duplicate or mark the active session once it is listed', () => {
    const listedActiveSession = session('session-1', 'First')
    render(
      <SessionsPanel
        sessions={[
          listedActiveSession,
          session('session-2', 'Second'),
        ]}
        activeSession={listedActiveSession}
        labId="lab-1"
        canManageSessions
      />,
    )

    expect(screen.getAllByRole('button', { name: /^(Selected|Select) session/ }))
      .toHaveLength(2)
    expect(screen.queryByText('LINKED')).not.toBeInTheDocument()
    expect(screen.getByRole('button', { name: 'Delete session First' })).toBeInTheDocument()
  })

  it('allows the only session to reach the ordinary delete flow', async () => {
    const user = userEvent.setup()
    const onSessionDeleted = vi.fn()
    const onlySession = session('session-1', 'Only session')
    mockDeleteSession.mockResolvedValue({ session_id: 'session-1' })
    render(
      <SessionsPanel
        sessions={[onlySession]}
        labId="lab-1"
        activeSession={onlySession}
        canManageSessions
        onSessionDeleted={onSessionDeleted}
      />,
    )

    await user.click(screen.getByRole('button', { name: 'Delete session Only session' }))
    expect(screen.getByRole('alertdialog')).toHaveTextContent('Only session')
    await user.click(screen.getByRole('button', { name: 'Delete session' }))

    await waitFor(() => {
      expect(mockDeleteSession).toHaveBeenCalledWith({
        labId: 'lab-1',
        sessionId: 'session-1',
        operationId: 'session-1',
      })
    })
    expect(onSessionDeleted).toHaveBeenCalledWith('session-1')
  })

  it('reports an unavailable archive without exposing another user’s blocker', async () => {
    const user = userEvent.setup()
    const busySession = session('session-1', 'Busy')
    mockDeletePreview.can_archive_now = false
    render(
      <SessionsPanel
        sessions={[busySession]}
        labId="lab-1"
        activeSession={busySession}
        canManageSessions
      />,
    )

    await user.click(screen.getByRole('button', { name: 'Delete session Busy' }))
    expect(screen.getByText('Session cannot be archived right now.')).toBeInTheDocument()
    expect(screen.getByRole('button', { name: 'Delete session' })).toBeDisabled()
  })

  it('omits shared-session mutation controls for viewers', () => {
    const readOnlySession = session('session-1', 'Read only')
    render(
      <SessionsPanel
        sessions={[readOnlySession]}
        labId="lab-1"
        activeSession={readOnlySession}
        canManageSessions={false}
        onCreateSession={vi.fn()}
      />,
    )

    expect(screen.queryByRole('button', { name: 'Delete session Read only' }))
      .not.toBeInTheDocument()
    expect(screen.queryByRole('button', { name: 'New session' }))
      .not.toBeInTheDocument()
  })
})
