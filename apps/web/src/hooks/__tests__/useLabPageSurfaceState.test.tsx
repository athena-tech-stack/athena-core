import type { ReactNode } from 'react'
import { act, renderHook, waitFor } from '@testing-library/react'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { MemoryRouter, useLocation, useNavigate, useSearchParams } from 'react-router-dom'

import { useLabPageSurfaceState } from '../useLabPageSurfaceState'
import type { SessionSummary } from '@/types'

function session(id: string, title = id): SessionSummary {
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
    created_at: '2026-03-11T00:00:00Z',
    last_activity: '2026-03-11T00:00:00Z',
  }
}

const firstSession = session('session-1', 'First')
const secondSession = session('session-2', 'Second')

function LocationSearchProbe({
  onSearch,
}: {
  onSearch: (search: string) => void
}) {
  onSearch(useLocation().search)
  return null
}

function createWrapper(
  initialEntry: string,
  onSearch: (search: string) => void,
) {
  return ({ children }: { children: ReactNode }) => (
    <MemoryRouter initialEntries={[initialEntry]}>
      <LocationSearchProbe onSearch={onSearch} />
      {children}
    </MemoryRouter>
  )
}

function renderSurfaceState(
  initialEntry: string,
  initialSessions: SessionSummary[],
  exactSession: SessionSummary | null = null,
  openAgentPanel = vi.fn(),
  showAgent = false,
  closeAgentPanel = vi.fn(),
) {
  let latestSearch = ''
  const view = renderHook(
    ({ sessions }: { sessions: SessionSummary[] }) => {
      const [params] = useSearchParams()
      const sessionId = params.get('sessionId')
      return { ...useLabPageSurfaceState({
        labId: 'lab-1',
        sessions,
        requestedSession: sessions.find(session => session.id === sessionId)
          ?? (exactSession?.id === sessionId ? exactSession : null),
        sessionsLoading: false,
        showAgent,
        openAgentPanel,
        closeAgentPanel,
      }), navigate: useNavigate() }
    },
    {
      initialProps: { sessions: initialSessions },
      wrapper: createWrapper(
        initialEntry,
        (search) => { latestSearch = search },
      ),
    },
  )
  return {
    ...view,
    getSearch: () => latestSearch,
  }
}

describe('useLabPageSurfaceState', () => {
  it.each(['workspace', 'notes', 'runsView'] as const)('opens the current Session on Home from %s without changing its Agent', tab => {
    const openAgentPanel = vi.fn()
    const closeAgentPanel = vi.fn()
    const { result, getSearch } = renderSurfaceState(
      `/app/labs/lab-1?sessionId=session-1&agentId=agent-1&tab=${tab}${tab === 'runsView' ? '&runId=run-1&gateId=gate-1&runFilter=all' : tab === 'notes' ? '&noteId=note-1' : ''}`,
      [firstSession, secondSession], null, openAgentPanel, true, closeAgentPanel,
    )
    openAgentPanel.mockClear()
    const previousSearch = getSearch()

    act(() => result.current.openSessionSurface({ sessionId: firstSession.id }))

    expect(result.current.activeTab).toBe('runs')
    expect(result.current.activeSession?.id).toBe(firstSession.id)
    expect(result.current.agentIdParam).toBe('agent-1')
    const params = new URLSearchParams(getSearch())
    for (const key of ['tab', 'runId', 'runFilter', 'gateId', 'noteId']) expect(params.has(key)).toBe(false)
    expect(openAgentPanel).not.toHaveBeenCalled()
    expect(closeAgentPanel).not.toHaveBeenCalled()

    act(() => result.current.navigate(-1))
    expect(getSearch()).toBe(previousSearch)
    expect(result.current.activeTab).toBe(tab)
    expect(result.current.agentIdParam).toBe('agent-1')
  })

  it('opens another Session on Home without carrying the previous Session\'s Agent or controller context', () => {
    const { result, getSearch } = renderSurfaceState(
      '/app/labs/lab-1?sessionId=session-1&agentId=agent-1&tab=runsView&runId=run-1&runFilter=all&sessionContextRunId=run-1&sessionContextNodeId=node-1',
      [firstSession, secondSession],
    )
    act(() => result.current.openSessionSurface({ sessionId: secondSession.id }))
    expect(result.current.activeTab).toBe('runs')
    expect(result.current.activeSession?.id).toBe(secondSession.id)
    expect(result.current.agentIdParam).toBeNull()
    expect(result.current.linkedSessionContext).toBeNull()
    expect(new URLSearchParams(getSearch()).get('runId')).toBeNull()
    expect(window.localStorage.getItem('athena.lab.last-selected-session:lab-1')).toBe(secondSession.id)
  })

  it('preserves an existing controller Agent and its read context when opening its Session on Home', () => {
    const openAgentPanel = vi.fn()
    const { result } = renderSurfaceState(
      '/app/labs/lab-1?sessionId=session-1&agentId=controller-agent&tab=runsView&runId=controller-run&runFilter=all&sessionContextRunId=controller-run&sessionContextNodeId=node-1',
      [firstSession], null, openAgentPanel,
    )
    openAgentPanel.mockClear()
    act(() => result.current.openSessionSurface({ sessionId: firstSession.id }))
    expect(result.current.activeTab).toBe('runs')
    expect(result.current.agentIdParam).toBe('controller-agent')
    expect(result.current.linkedSessionContext).toEqual({ sessionId: firstSession.id, runId: 'controller-run', nodeId: 'node-1' })
    expect(openAgentPanel).not.toHaveBeenCalled()
  })

  it.each([firstSession, secondSession])('does not open the sidebar when Session $id navigation is followed by default Agent reconciliation', target => {
    const openAgentPanel = vi.fn()
    const { result } = renderSurfaceState(
      '/app/labs/lab-1?sessionId=session-1&agentId=agent-1&tab=notes',
      [firstSession, secondSession], null, openAgentPanel, false,
    )
    openAgentPanel.mockClear()

    act(() => result.current.openSessionSurface({ sessionId: target.id }))
    // The panel may still be mounted during its closing animation. Reporting
    // its selected/default Agent is a state update, not a request to reopen it.
    act(() => result.current.selectTranscript('default-agent'))
    expect(result.current.activeTab).toBe('runs')
    expect(result.current.agentIdParam).toBe('default-agent')
    expect(openAgentPanel).not.toHaveBeenCalled()

    act(() => result.current.openAgentSurface({ sessionId: target.id, agentId: 'default-agent' }))
    expect(openAgentPanel).toHaveBeenCalledOnce()
  })

  it('opens the sidebar for an external Agent route and browser Back, but not a Session-only route', () => {
    const openAgentPanel = vi.fn()
    const { result } = renderSurfaceState(
      '/app/labs/lab-1?sessionId=session-1',
      [firstSession, secondSession], null, openAgentPanel,
    )
    expect(openAgentPanel).not.toHaveBeenCalled()
    act(() => result.current.navigate('/app/labs/lab-1?sessionId=session-2&agentId=agent-2'))
    expect(openAgentPanel).toHaveBeenCalledOnce()
    openAgentPanel.mockClear()
    act(() => result.current.navigate('/app/labs/lab-1?sessionId=session-1'))
    expect(openAgentPanel).not.toHaveBeenCalled()
    act(() => result.current.navigate(-1))
    expect(result.current.agentIdParam).toBe('agent-2')
    expect(openAgentPanel).toHaveBeenCalledOnce()
  })

  it('does not let an older Run link replace a newer Session Home navigation', () => {
    const { result } = renderSurfaceState(
      '/app/labs/lab-1?sessionId=session-1&agentId=agent-1&tab=workspace',
      [firstSession],
    )
    const finishRun = result.current.beginRunNavigation()
    act(() => result.current.openSessionSurface({ sessionId: firstSession.id }))
    act(() => finishRun('late-run'))
    expect(result.current.activeTab).toBe('runs')
    expect(result.current.activeRunsViewRunId).toBeNull()
    expect(result.current.agentIdParam).toBe('agent-1')
  })

  it.each(['workspace', 'notes', 'runsView'] as const)('reopens the selected Agent panel without leaving %s', tab => {
    const openAgentPanel = vi.fn()
    const { result, getSearch } = renderSurfaceState(
      `/app/labs/lab-1?sessionId=session-1&agentId=agent-1&tab=${tab}${tab === 'runsView' ? '&runId=run-1&runFilter=session' : ''}`,
      [firstSession], null, openAgentPanel,
    )
    openAgentPanel.mockClear()
    const before = getSearch()
    act(() => result.current.openAgentSurface({ sessionId: 'session-1', agentId: 'agent-1' }))
    expect(openAgentPanel).toHaveBeenCalled()
    expect(result.current.activeTab).toBe(tab)
    expect(getSearch()).toBe(before)
  })

  it('selects an Agent in another Session while keeping the current Inspector and its Runs', () => {
    const openAgentPanel = vi.fn()
    const { result, getSearch } = renderSurfaceState(
      '/app/labs/lab-1?sessionId=session-1&tab=runsView&runId=run-1&runFilter=session&inspectorId=comparison&attachmentId=attachment-1&runIds=run-1%2Crun-2',
      [firstSession, secondSession], null, openAgentPanel,
    )
    act(() => result.current.openAgentSurface({ sessionId: 'session-2', agentId: 'agent-2' }))
    expect(openAgentPanel).toHaveBeenCalled()
    expect(result.current.activeSession?.id).toBe('session-2')
    expect(result.current.agentIdParam).toBe('agent-2')
    expect(result.current.activeTab).toBe('runsView')
    expect(result.current.activeRunsViewRunId).toBe('run-1')
    expect(result.current.runsViewFilterMode).toBe('all')
    expect(result.current.runOpenRequest).toMatchObject({ runId: 'run-1', inspector: {
      id: 'comparison', attachmentId: 'attachment-1', runIds: ['run-1', 'run-2'],
    } })
    expect(new URLSearchParams(getSearch()).get('runIds')).toBe('run-1,run-2')
  })

  it('clears controller context when an ordinary Agent is selected without leaving the note', () => {
    const { result, getSearch } = renderSurfaceState(
      '/app/labs/lab-1?sessionId=session-1&agentId=controller-agent&tab=notes&noteId=evidence&sessionContextRunId=controller-run&sessionContextNodeId=node-1',
      [firstSession, secondSession],
    )
    act(() => result.current.openAgentSurface({ sessionId: 'session-2', agentId: 'agent-2' }))
    expect(result.current.activeTab).toBe('notes')
    expect(result.current.activeSession?.id).toBe('session-2')
    expect(result.current.linkedSessionContext).toBeNull()
    const params = new URLSearchParams(getSearch())
    expect(params.get('noteId')).toBe('evidence')
    expect(params.get('agentId')).toBe('agent-2')
    expect(params.has('sessionContextRunId')).toBe(false)
    expect(params.has('sessionContextNodeId')).toBe(false)
  })

  it('opens a controller Agent through its exact Run/node surface', () => {
    const openAgentPanel = vi.fn()
    const { result } = renderSurfaceState('/app/labs/lab-1?sessionId=session-1&tab=workspace', [firstSession, secondSession], null, openAgentPanel)
    act(() => result.current.openAgentSurface({
      sessionId: 'session-2', agentId: 'controller-agent', controller: { runId: 'controller-run', nodeId: 'node-1' },
    }))
    expect(openAgentPanel).toHaveBeenCalled()
    expect(result.current.activeTab).toBe('runsView')
    expect(result.current.activeRunsViewRunId).toBe('controller-run')
    expect(result.current.agentIdParam).toBe('controller-agent')
    expect(result.current.linkedSessionContext).toEqual({ sessionId: 'session-2', runId: 'controller-run', nodeId: 'node-1' })
  })

  it('opens a linked Inspector in its owning Session and keeps the full view in the route', () => {
    const { result, getSearch } = renderSurfaceState('/app/labs/lab-1?sessionId=session-1&tab=notes', [firstSession, secondSession])
    const inspector = { id: 'comparison', attachmentId: 'attachment-2', runIds: ['run-2', 'run-1'] }
    act(() => result.current.openRunView('run-2', { sessionId: secondSession.id, inspector }))
    expect(result.current.activeSession?.id).toBe(secondSession.id)
    expect(result.current.activeTab).toBe('runsView')
    expect(result.current.runsViewFilterMode).toBe('all')
    expect(result.current.runOpenRequest).toMatchObject({ runId: 'run-2', inspector })
    const params = new URLSearchParams(getSearch())
    expect(params.get('inspectorId')).toBe('comparison')
    expect(params.get('attachmentId')).toBe('attachment-2')
    expect(params.get('runIds')).toBe('run-2,run-1')
    act(() => result.current.openRunView('run-3'))
    expect(result.current.runOpenRequest?.inspector).toBeUndefined()
    expect(new URLSearchParams(getSearch()).has('inspectorId')).toBe(false)
    expect(new URLSearchParams(getSearch()).has('runIds')).toBe(false)
  })

  it('retains an externally opened Inspector selection while its owning Session loads', () => {
    const { result, rerender } = renderSurfaceState('/app/labs/lab-1?sessionId=session-2&tab=runsView&runId=run-2&inspectorId=comparison&attachmentId=attachment-2&runIds=run-2%2Crun-1&runFilter=all', [])
    rerender({ sessions: [firstSession, secondSession] })
    expect(result.current.activeSession?.id).toBe(secondSession.id)
    expect(result.current.runOpenRequest).toMatchObject({
      runId: 'run-2', inspector: { id: 'comparison', attachmentId: 'attachment-2', runIds: ['run-2', 'run-1'] },
    })
  })

  it.each(['gateId', 'artifactId'] as const)('retains an external %s selection while the default Session loads', (key) => {
    const { result, rerender, getSearch } = renderSurfaceState(`/app/labs/lab-1?tab=runsView&runId=run-1&${key}=object-1&runFilter=all`, [])
    rerender({ sessions: [firstSession] })
    expect(new URLSearchParams(getSearch()).get(key)).toBe('object-1')
    expect(result.current.runOpenRequest).toMatchObject({ runId: 'run-1', [key]: 'object-1' })
  })

  it('opens the Gate from an external route and clears that selection when choosing another Run', () => {
    const { result, getSearch } = renderSurfaceState('/app/labs/lab-1?tab=runsView&runId=run-1&gateId=gate-1&runFilter=all', [firstSession])
    expect(result.current.runOpenRequest).toMatchObject({ runId: 'run-1', gateId: 'gate-1' })
    act(() => result.current.openRunView('run-2'))
    expect(result.current.runOpenRequest).toMatchObject({ runId: 'run-2', gateId: null })
    expect(new URLSearchParams(getSearch()).has('gateId')).toBe(false)
  })

  it('preserves resolved absence even when the collection still contains the requested session', () => {
    const { result } = renderHook(() => useLabPageSurfaceState({
      labId: 'lab-1',
      sessions: [firstSession],
      requestedSession: null,
      sessionsLoading: false,
      showAgent: false,
      openAgentPanel: vi.fn(),
      closeAgentPanel: vi.fn(),
    }), {
      wrapper: createWrapper('/app/labs/lab-1?sessionId=session-1', () => {}),
    })

    expect(result.current.activeSession).toBeNull()
    expect(result.current.sessionIdParam).toBe('session-1')
  })

  it('restores run selection and all-runs filter after a tab round trip', () => {
    const { result, getSearch } = renderSurfaceState(
      '/app/labs/lab-1?sessionId=session-1&tab=runsView&runId=run-b&runFilter=all',
      [firstSession, secondSession],
    )
    act(() => result.current.setActiveTab('workspace'))
    expect(result.current.activeTab).toBe('workspace')
    expect(new URLSearchParams(getSearch()).get('runId')).toBeNull()
    expect(result.current.activeRunsViewRunId).toBe('run-b')
    expect(result.current.runsViewFilterMode).toBe('all')
    act(() => result.current.setActiveTab('runsView'))
    expect(new URLSearchParams(getSearch()).get('runId')).toBe('run-b')
    expect(new URLSearchParams(getSearch()).get('runFilter')).toBe('all')
  })

  it.each(['runsView', 'workspace'] as const)('preserves All Runs when opening a run from %s', (tab) => {
    const { result, getSearch } = renderSurfaceState(
      '/app/labs/lab-1?sessionId=session-1&tab=runsView&runId=run-a&runFilter=all',
      [firstSession, secondSession],
    )
    act(() => result.current.setActiveTab(tab))
    const complete = result.current.beginRunNavigation()
    act(() => expect(complete('new-run', { sessionId: 'session-1' })).toBe(true))
    expect(result.current.runsViewFilterMode).toBe('all')
    expect(new URLSearchParams(getSearch()).get('runFilter')).toBe('all')
    expect(result.current.activeRunsViewRunId).toBe('new-run')
  })

  it.each(['runsView', 'workspace'] as const)('preserves All Runs and selection across a session change from %s', (tab) => {
    const { result } = renderSurfaceState(
      '/app/labs/lab-1?sessionId=session-1&tab=runsView&runId=run-a&runFilter=all',
      [firstSession, secondSession],
    )
    act(() => result.current.setActiveTab(tab))
    act(() => result.current.handleSelectSessionSurface('session-2'))
    expect(result.current.runsViewFilterMode).toBe('all')
    expect(result.current.activeRunsViewRunId).toBe('run-a')
    act(() => result.current.setActiveTab('runsView'))
    expect(result.current.runsViewFilterMode).toBe('all')
    expect(result.current.activeRunsViewRunId).toBe('run-a')
    act(() => result.current.setRunsViewFilterMode('session'))
    expect(result.current.runsViewFilterMode).toBe('session')
  })

  it('resets the selected run when switching sessions in session scope', () => {
    const { result } = renderSurfaceState(
      '/app/labs/lab-1?sessionId=session-1&tab=runsView&runId=run-a&runFilter=session',
      [firstSession, secondSession],
    )
    act(() => result.current.handleSelectSessionSurface('session-2'))
    expect(result.current.runsViewFilterMode).toBe('session')
    expect(result.current.activeRunsViewRunId).toBeNull()
  })

  it.each([
    ['all', 'session-1', 'all'],
    ['all', 'session-2', 'all'],
    ['all', null, 'all'],
    ['session', 'session-1', 'session'],
    ['session', 'session-2', 'all'],
    ['session', null, 'all'],
  ] as const)('opens a target launched in %s / %s with scope %s', (scope, targetLaunchSessionId, expected) => {
    const { result } = renderSurfaceState(
      `/app/labs/lab-1?sessionId=session-1&tab=runsView&runFilter=${scope}`,
      [firstSession, secondSession],
    )
    act(() => result.current.openRunView('target-run', { targetLaunchSessionId }))
    expect(result.current.runsViewFilterMode).toBe(expected)
    expect(result.current.activeSession?.id).toBe('session-1')
    expect(result.current.activeRunsViewRunId).toBe('target-run')
  })

  it('honors browser back and forward over the remembered run', () => {
    const { result } = renderSurfaceState(
      '/app/labs/lab-1?sessionId=session-1&tab=runsView&runId=run-a&runFilter=all',
      [firstSession],
    )
    act(() => result.current.navigate('/app/labs/lab-1?sessionId=session-1&tab=runsView&runId=run-b&runFilter=session'))
    expect(result.current.activeRunsViewRunId).toBe('run-b')
    act(() => result.current.navigate(-1))
    expect(result.current.activeRunsViewRunId).toBe('run-a')
    expect(result.current.runsViewFilterMode).toBe('all')
    act(() => result.current.navigate(1))
    expect(result.current.activeRunsViewRunId).toBe('run-b')
    expect(result.current.runsViewFilterMode).toBe('session')
  })

  it.each([null, secondSession])('opens sessionless browser run links using the resolved session (%s)', (stored) => {
    if (stored) window.localStorage.setItem('athena.lab.last-selected-session:lab-1', stored.id)
    const selected = stored ?? firstSession
    const { result, getSearch } = renderSurfaceState(
      '/app/labs/lab-1?tab=runsView&runId=run-a&runFilter=all',
      [firstSession, secondSession],
    )
    act(() => result.current.navigate('?tab=runsView&runId=run-b&runFilter=all'))
    expect(result.current.runOpenRequest?.runId).toBe('run-b')
    expect(new URLSearchParams(getSearch()).get('sessionId')).toBe(selected.id)
    act(() => result.current.navigate(-1))
    expect(result.current.runOpenRequest?.runId).toBe('run-a')
    act(() => result.current.navigate(1))
    expect(result.current.runOpenRequest?.runId).toBe('run-b')
  })

  it('updates hidden run selection without reopening Runs and lets exact links win', () => {
    const { result } = renderSurfaceState(
      '/app/labs/lab-1?sessionId=session-1&tab=runsView&runId=run-b&runFilter=all',
      [firstSession, secondSession],
    )
    act(() => result.current.setActiveTab('compute'))
    act(() => result.current.reconcileRunSelection('fallback-run'))
    expect(result.current.activeTab).toBe('compute')
    expect(result.current.activeRunsViewRunId).toBe('fallback-run')
    act(() => result.current.openRunView('exact-run'))
    expect(result.current.activeTab).toBe('runsView')
    expect(result.current.activeRunsViewRunId).toBe('exact-run')
    act(() => result.current.setActiveTab('workspace'))
    act(() => result.current.handleSelectSessionSurface('session-2'))
    expect(result.current.activeRunsViewRunId).toBe('exact-run')
    act(() => result.current.setActiveTab('runsView'))
    expect(result.current.activeRunsViewRunId).toBe('exact-run')
    expect(result.current.runsViewFilterMode).toBe('all')
  })

  it.each(['tab', 'session', 'target', 'interaction', 'history', 'unmount'] as const)(
    'rejects pending navigation after a newer %s intent', (change) => {
      const { result, unmount } = renderSurfaceState(
        '/app/labs/lab-1?sessionId=session-1&tab=runsView&runId=run-a&runFilter=all',
        [firstSession, secondSession],
      )
      const complete = result.current.beginRunNavigation()
      act(() => {
        if (change === 'tab') result.current.setActiveTab('workspace')
        if (change === 'session') result.current.handleSelectSessionSurface('session-2')
        if (change === 'target') result.current.openRunView('run-b')
        if (change === 'interaction') result.current.invalidateRunNavigation()
        if (change === 'history') result.current.navigate('?sessionId=session-1&tab=runsView&runId=run-c&runFilter=all')
        if (change === 'unmount') unmount()
      })
      const before = result.current.activeRunsViewRunId
      act(() => expect(complete('late-run')).toBe(false))
      expect(result.current.activeRunsViewRunId).toBe(before)
    },
  )

  it('allows the current async intent once and rejects out-of-order completions', () => {
    const { result } = renderSurfaceState('/app/labs/lab-1?sessionId=session-1', [firstSession])
    const older = result.current.beginRunNavigation()
    const current = result.current.beginRunNavigation()
    act(() => expect(current('new-run', { artifactId: 'artifact-1' })).toBe(true))
    act(() => expect(older('old-run')).toBe(false))
    act(() => expect(current('duplicate-run')).toBe(false))
    expect(result.current.activeTab).toBe('runsView')
    expect(result.current.runOpenRequest).toMatchObject({ runId: 'new-run', artifactId: 'artifact-1' })
  })

  it('shares one navigation order between reference and run opens', () => {
    const { result } = renderSurfaceState('/app/labs/lab-1?sessionId=session-1', [firstSession])
    const commit = vi.fn()
    const olderReference = result.current.beginSurfaceNavigation()
    const run = result.current.beginRunNavigation()
    act(() => expect(olderReference(commit)).toBe(false))
    const reference = result.current.beginSurfaceNavigation()
    act(() => expect(run('stale-run')).toBe(false))
    act(() => expect(reference(commit)).toBe(true))
    act(() => expect(reference(commit)).toBe(false))
    expect(commit).toHaveBeenCalledTimes(1)
  })

  it('lets an explicit pending open finish after background selection reconciliation', () => {
    const { result } = renderSurfaceState(
      '/app/labs/lab-1?sessionId=session-1&tab=runsView&runId=run-a&runFilter=all', [firstSession],
    )
    const complete = result.current.beginRunNavigation()
    act(() => result.current.reconcileRunSelection('fallback'))
    act(() => expect(complete('requested-run')).toBe(true))
    expect(result.current.activeRunsViewRunId).toBe('requested-run')
  })

  it('distinguishes same-run exact opens from tab resume and background reconciliation', () => {
    const { result } = renderSurfaceState('/app/labs/lab-1?sessionId=session-1', [firstSession])
    act(() => result.current.openRunView('run-a'))
    const first = result.current.runOpenRequest
    act(() => result.current.setActiveTab('workspace'))
    act(() => result.current.setActiveTab('runsView'))
    expect(result.current.runOpenRequest).toBe(first)
    act(() => result.current.reconcileRunSelection('run-b'))
    expect(result.current.runOpenRequest).toBe(first)
    act(() => result.current.openRunView('run-b'))
    const second = result.current.runOpenRequest
    act(() => result.current.openRunView('run-b', { artifactId: 'artifact-b' }))
    expect(result.current.runOpenRequest?.version).not.toBe(second?.version)
    expect(result.current.runOpenRequest?.artifactId).toBe('artifact-b')
    act(() => result.current.navigate('?sessionId=session-1&tab=runsView&runId=run-b&runFilter=session'))
    expect(result.current.runOpenRequest?.artifactId).toBeNull()
  })

  it('uses the current tab for captured reconciliation and rejects an old session lifetime', () => {
    const { result } = renderSurfaceState(
      '/app/labs/lab-1?sessionId=session-1&tab=runsView&runId=run-a&runFilter=all',
      [firstSession, secondSession],
    )
    const reconcile = result.current.reconcileRunSelection
    act(() => result.current.setActiveTab('workspace'))
    act(() => reconcile('fallback'))
    expect(result.current.activeTab).toBe('workspace')
    expect(result.current.activeRunsViewRunId).toBe('fallback')
    act(() => result.current.handleSelectSessionSurface('session-2'))
    act(() => result.current.handleSelectSessionSurface('session-1'))
    act(() => reconcile('stale-fallback'))
    expect(result.current.activeRunsViewRunId).toBe('fallback')
  })

  beforeEach(() => {
    window.localStorage.clear()
  })

  afterEach(() => {
    window.localStorage.clear()
  })

  it.each([true, false])('moves away from a deleted session (remaining: %s)', (remaining) => {
    const { result, rerender, getSearch } = renderSurfaceState(
      '/app/labs/lab-1?tab=runsView&sessionId=session-1&agentId=agent-1&sessionContextRunId=run-1&sessionContextNodeId=node-1&runId=run-1',
      remaining ? [firstSession, secondSession] : [firstSession],
    )
    rerender({ sessions: remaining ? [secondSession] : [] })
    act(() => result.current.handleSessionDeleted('session-1'))
    expect(result.current.activeSession?.id ?? null).toBe(remaining ? 'session-2' : null)
    const params = new URLSearchParams(getSearch())
    expect(params.get('sessionId')).toBe(remaining ? 'session-2' : null)
    for (const key of ['agentId', 'sessionContextRunId', 'sessionContextNodeId', 'runId']) {
      expect(params.has(key)).toBe(false)
    }
    expect(window.localStorage.getItem('athena.lab.last-selected-session:lab-1'))
      .toBe(remaining ? 'session-2' : null)
  })

  it('preserves selection when another session is deleted', () => {
    const { result, getSearch } = renderSurfaceState(
      '/app/labs/lab-1?sessionId=session-2&agentId=agent-2', [firstSession, secondSession],
    )
    const before = getSearch()
    act(() => result.current.handleSessionDeleted('session-1'))
    expect(getSearch()).toBe(before)
    expect(result.current.activeSession?.id).toBe('session-2')
  })

  it('invalidates prior selection synchronously and retains a new intent through its own route commit', () => {
    const { result } = renderSurfaceState(
      '/app/labs/lab-1?sessionId=session-1&agentId=agent-1',
      [firstSession, secondSession],
    )
    const initial = result.current.selectionOrder.begin()
    let selected = initial
    act(() => {
      result.current.selectTranscript('agent-2')
      expect(initial.isCurrent()).toBe(false)
      selected = result.current.selectionOrder.begin()
    })
    expect(selected.isCurrent()).toBe(true)
    act(() => result.current.selectTranscript('agent-1'))
    expect(selected.isCurrent()).toBe(false)
  })

  it('invalidates selection on browser back and forward even when returning to the same Agent', () => {
    const { result } = renderSurfaceState(
      '/app/labs/lab-1?sessionId=session-1&agentId=agent-1',
      [firstSession, secondSession],
    )
    act(() => result.current.selectTranscript('agent-2', false))
    const beforeBack = result.current.selectionOrder.begin()
    act(() => result.current.navigate(-1))
    expect(result.current.agentIdParam).toBe('agent-1')
    expect(beforeBack.isCurrent()).toBe(false)
    const afterBack = result.current.selectionOrder.begin()
    act(() => result.current.navigate(1))
    expect(result.current.agentIdParam).toBe('agent-2')
    expect(afterBack.isCurrent()).toBe(false)
  })

  it('invalidates an external re-entry to the same route identity', () => {
    const route = '/app/labs/lab-1?sessionId=session-1&agentId=agent-1'
    const { result } = renderSurfaceState(route, [firstSession, secondSession])
    const intent = result.current.selectionOrder.begin()
    act(() => {
      result.current.navigate('/app/labs/lab-1?sessionId=session-1&agentId=agent-2')
      result.current.navigate(route)
    })
    expect(result.current.agentIdParam).toBe('agent-1')
    expect(intent.isCurrent()).toBe(false)
  })

  it('uses a valid URL session before storage and API order', async () => {
    window.localStorage.setItem(
      'athena.lab.last-selected-session:lab-1',
      firstSession.id,
    )
    const { result } = renderSurfaceState(
      `/app/labs/lab-1?sessionId=${secondSession.id}`,
      [firstSession, secondSession],
    )

    expect(result.current.activeSession?.id).toBe(secondSession.id)
    await waitFor(() => {
      expect(window.localStorage.getItem(
        'athena.lab.last-selected-session:lab-1',
      )).toBe(secondSession.id)
    })
  })

  it('hydrates an exact linked session without adding it to the visible collection', async () => {
    const linkedSession = session('linked-session', 'Linked')
    const { result, getSearch } = renderSurfaceState(
      '/app/labs/lab-1?sessionId=linked-session&agentId=linked-agent',
      [firstSession],
      linkedSession,
    )

    expect(result.current.activeSession?.id).toBe(linkedSession.id)
    await waitFor(() => {
      const search = new URLSearchParams(getSearch())
      expect(search.get('sessionId')).toBe(linkedSession.id)
      expect(search.get('agentId')).toBe('linked-agent')
    })
  })

  it('opens the agent panel for a URL-addressed agent surface', async () => {
    const openAgentPanel = vi.fn()
    renderSurfaceState(
      `/app/labs/lab-1?sessionId=${firstSession.id}&agentId=agent-1`,
      [firstSession],
      null,
      openAgentPanel,
    )

    await waitFor(() => {
      expect(openAgentPanel).toHaveBeenCalled()
    })
  })

  it('uses a valid stored session when the URL has no session', async () => {
    window.localStorage.setItem(
      'athena.lab.last-selected-session:lab-1',
      secondSession.id,
    )
    const { result } = renderSurfaceState(
      '/app/labs/lab-1',
      [firstSession, secondSession],
    )

    await waitFor(() => {
      expect(result.current.sessionIdParam).toBe(secondSession.id)
    })
    expect(result.current.activeSession?.id).toBe(secondSession.id)
  })

  it('uses the first session in API order when URL and storage are absent', async () => {
    const { result } = renderSurfaceState(
      '/app/labs/lab-1',
      [secondSession, firstSession],
    )

    await waitFor(() => {
      expect(result.current.sessionIdParam).toBe(secondSession.id)
    })
    expect(result.current.activeSession?.id).toBe(secondSession.id)
  })

  it('defaults the Runs view to the active session', async () => {
    const { result } = renderSurfaceState(
      '/app/labs/lab-1?tab=runsView',
      [firstSession],
    )

    await waitFor(() => {
      expect(result.current.sessionIdParam).toBe(firstSession.id)
      expect(result.current.runsViewFilterMode).toBe('session')
    })
  })

  it('preserves explicit all-runs scope while normalizing the session URL', async () => {
    const { result, getSearch } = renderSurfaceState(
      '/app/labs/lab-1?tab=runsView&runFilter=all',
      [firstSession],
    )

    await waitFor(() => {
      expect(result.current.sessionIdParam).toBe(firstSession.id)
      expect(result.current.runsViewFilterMode).toBe('all')
      expect(new URLSearchParams(getSearch()).get('runFilter')).toBe('all')
    })
  })

  it('preserves explicit all-runs scope when selecting another run', async () => {
    const { result, getSearch } = renderSurfaceState(
      '/app/labs/lab-1?tab=runsView&runFilter=all&runId=run-1',
      [firstSession],
    )

    await waitFor(() => {
      const search = new URLSearchParams(getSearch())
      expect(result.current.sessionIdParam).toBe(firstSession.id)
      expect(result.current.runsViewFilterMode).toBe('all')
      expect(search.get('runId')).toBe('run-1')
    })

    act(() => {
      result.current.openRunView('run-2')
    })

    await waitFor(() => {
      const search = new URLSearchParams(getSearch())
      expect(search.get('runId')).toBe('run-2')
      expect(search.get('runFilter')).toBe('all')
      expect(search.get('sessionId')).toBe(firstSession.id)
    })
  })

  it.each([false, true])('opens the run origin on the current Run preserving sidebar visibility (%s) and clearing controller context', async (showAgent) => {
    const openAgentPanel = vi.fn()
    const closeAgentPanel = vi.fn()
    const { result, getSearch } = renderSurfaceState(
      '/app/labs/lab-1?sessionId=child-session&agentId=child-agent&tab=runsView&runFilter=all&runId=run-1&sessionContextRunId=run-1&sessionContextNodeId=node-1',
      [firstSession],
      session('child-session', 'Child'),
      openAgentPanel,
      showAgent,
      closeAgentPanel,
    )
    openAgentPanel.mockClear()

    act(() => {
      result.current.openRunSessionSurface({ sessionId: firstSession.id })
    })

    await waitFor(() => {
      const search = new URLSearchParams(getSearch())
      expect(result.current.activeTab).toBe('runsView')
      expect(search.get('tab')).toBe('runsView')
      expect(search.get('runId')).toBe('run-1')
      expect(search.get('runFilter')).toBe('all')
      expect(search.get('sessionId')).toBe(firstSession.id)
      expect(search.get('agentId')).toBeNull()
      expect(search.get('sessionContextRunId')).toBeNull()
      expect(search.get('sessionContextNodeId')).toBeNull()
      expect(result.current.linkedSessionContext).toBeNull()
      expect(openAgentPanel).not.toHaveBeenCalled()
      expect(closeAgentPanel).not.toHaveBeenCalled()
    })
  })

  it('opens a node Session on the current Run and requires an exact Agent action to open its controller chat', () => {
    const openAgentPanel = vi.fn()
    const { result, getSearch } = renderSurfaceState(
      '/app/labs/lab-1?sessionId=session-1&tab=runsView&runFilter=session&runId=run-1',
      [firstSession, secondSession],
      null,
      openAgentPanel,
    )

    act(() => result.current.openRunSessionSurface({ sessionId: secondSession.id }))

    expect(result.current.activeTab).toBe('runsView')
    expect(new URLSearchParams(getSearch()).get('runId')).toBe('run-1')
    expect(new URLSearchParams(getSearch()).get('runFilter')).toBe('all')
    expect(result.current.activeSession?.id).toBe(secondSession.id)
    expect(result.current.agentIdParam).toBeNull()
    expect(result.current.linkedSessionContext).toBeNull()
    expect(openAgentPanel).not.toHaveBeenCalled()
    const sessionSearch = getSearch()

    act(() => result.current.openAgentSurface({
      sessionId: secondSession.id,
      agentId: 'agent-1',
      controller: { runId: 'run-1', nodeId: 'node-1' },
    }))

    expect(openAgentPanel).toHaveBeenCalled()
    const search = new URLSearchParams(getSearch())
    expect(search.get('sessionId')).toBe(secondSession.id)
    expect(search.get('agentId')).toBe('agent-1')
    expect(search.get('runId')).toBe('run-1')
    expect(search.get('sessionContextNodeId')).toBe('node-1')
    openAgentPanel.mockClear()

    act(() => result.current.navigate(-1))
    expect(getSearch()).toBe(sessionSearch)
    expect(result.current.activeTab).toBe('runsView')
    expect(openAgentPanel).not.toHaveBeenCalled()
  })

  it('does not accept the removed surface run-filter value', async () => {
    const { result, getSearch } = renderSurfaceState(
      `/app/labs/lab-1?sessionId=${firstSession.id}&tab=runsView&runFilter=surface`,
      [firstSession],
    )

    await waitFor(() => {
      expect(result.current.runsViewFilterMode).toBe('session')
      expect(new URLSearchParams(getSearch()).get('runFilter')).toBe('session')
    })
  })

  it('preserves an unresolved exact link instead of creating a zero-session fallback', async () => {
    const { result, getSearch } = renderSurfaceState(
      '/app/labs/lab-1?sessionId=missing&agentId=private-agent&tab=runsView&runFilter=session',
      [],
    )

    expect(result.current.activeSession).toBeNull()
    expect(result.current.sessionIdParam).toBe('missing')
    expect(result.current.agentIdParam).toBe('private-agent')
    expect(new URLSearchParams(getSearch()).get('sessionId')).toBe('missing')
  })

  it('fails closed for an unresolved exact session instead of selecting a visible peer', () => {
    const { result, getSearch } = renderSurfaceState(
      '/app/labs/lab-1?sessionId=missing&agentId=private-agent',
      [firstSession],
    )

    expect(result.current.activeSession).toBeNull()
    expect(result.current.sessionIdParam).toBe('missing')
    expect(result.current.agentIdParam).toBe('private-agent')
    expect(new URLSearchParams(getSearch()).get('sessionId')).toBe('missing')
  })

  it('does not rewrite an exact route when its session leaves the collection', async () => {
    const { result, rerender } = renderSurfaceState(
      `/app/labs/lab-1?sessionId=${firstSession.id}&agentId=agent-1&tab=runsView&runFilter=session`,
      [firstSession],
    )

    rerender({ sessions: [] })

    await waitFor(() => {
      expect(result.current.activeSession).toBeNull()
      expect(result.current.sessionIdParam).toBe(firstSession.id)
      expect(result.current.agentIdParam).toBe('agent-1')
      expect(result.current.runsViewFilterMode).toBe('all')
    })
  })

  it('opens the peer-session create dialog without resolving a parent', () => {
    const { result } = renderSurfaceState(
      '/app/labs/lab-1',
      [firstSession],
    )

    act(() => {
      result.current.handleSessionCreateRequested()
    })

    expect(result.current.createSessionDialogOpen).toBe(true)
  })
})
