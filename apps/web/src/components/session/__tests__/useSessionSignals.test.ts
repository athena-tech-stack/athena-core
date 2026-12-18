import { createElement, type ReactNode } from 'react'
import { MemoryRouter } from 'react-router-dom'
import { useLabPageSurfaceState } from '@/hooks/useLabPageSurfaceState'
import { act, renderHook } from '@testing-library/react'
import { afterEach, describe, expect, it, vi } from 'vitest'

import type { SessionEntry, SessionEntrySignal } from '@/types'
import { maxSessionEntrySeq, useSessionSignals } from '../useSessionSignals'

function sessionEntry(seq: number, signals: SessionEntrySignal[] = []): SessionEntry {
  return {
    id: `entry-${seq}`,
    transcript_id: 'transcript-1',
    seq,
    kind: 'system_notice',
    display_text: null,
    output: null,
    signals,
    created_at: '2026-08-25T00:00:00Z',
  }
}

describe('useSessionSignals', () => {
  afterEach(() => {
    vi.useRealTimers()
  })

  it('finds the latest sequence in unordered history and handles empty history', () => {
    expect(maxSessionEntrySeq([])).toBe(0)
    expect(maxSessionEntrySeq([
      sessionEntry(7),
      sessionEntry(2),
      sessionEntry(11),
    ])).toBe(11)
  })

  it.each(['stay', 'tab', 'target'] as const)('respects navigation after arming (%s)', (change) => {
    const { result, rerender } = renderHook(({ entries }: { entries: SessionEntry[] }) => {
      const surface = useLabPageSurfaceState({
        labId: 'lab-1', sessions: [], requestedSession: null, sessionsLoading: false, showAgent: false,
        openAgentPanel: vi.fn(), closeAgentPanel: vi.fn(),
      })
      const signals = useSessionSignals({
        activeSessionId: 'session-1', entries,
        beginSessionRunNavigation: (sessionId) => {
          const complete = surface.beginRunNavigation()
          return runId => { complete(runId, { sessionId }) }
        },
      })
      return { surface, signals }
    }, {
      initialProps: { entries: [] as SessionEntry[] },
      wrapper: ({ children }: { children: ReactNode }) => createElement(MemoryRouter, {
        initialEntries: ['/?sessionId=session-1&tab=workspace'], children,
      }),
    })
    act(() => result.current.signals.armSessionRunNavigation('session-1', 0))
    act(() => {
      if (change === 'tab') result.current.surface.setActiveTab('compute')
      if (change === 'target') result.current.surface.openRunView('chosen-run')
    })
    rerender({ entries: [sessionEntry(1, [{ kind: 'run_target', run_id: 'announced-run' }])] })
    expect(result.current.surface.activeRunsViewRunId).toBe(
      change === 'stay' ? 'announced-run' : change === 'target' ? 'chosen-run' : null,
    )
    expect(result.current.surface.activeTab).toBe(change === 'tab' ? 'compute' : 'runsView')
  })

  it('navigates once when a newer entry announces a run target', () => {
    const onSessionRunStarted = vi.fn()
    const initialEntries = [
      sessionEntry(3, [{ kind: 'run_target', run_id: 'historical-run' }]),
    ]
    const { result, rerender } = renderHook(
      ({ entries }: { entries: SessionEntry[] }) => useSessionSignals({
        activeSessionId: 'session-1',
        entries,
        beginSessionRunNavigation: () => onSessionRunStarted,
      }),
      { initialProps: { entries: initialEntries } },
    )

    act(() => result.current.armSessionRunNavigation('session-1', 3))
    expect(onSessionRunStarted).not.toHaveBeenCalled()

    const entriesWithRun = [
      ...initialEntries,
      sessionEntry(4),
      sessionEntry(5, [{ kind: 'run_target', run_id: 'run-5' }]),
    ]
    rerender({ entries: entriesWithRun })

    expect(onSessionRunStarted).toHaveBeenCalledOnce()
    expect(onSessionRunStarted).toHaveBeenCalledWith('run-5')

    rerender({ entries: [...entriesWithRun] })
    expect(onSessionRunStarted).toHaveBeenCalledOnce()
  })

  it('cancels pending navigation when the active session changes', () => {
    const onSessionRunStarted = vi.fn()
    const { result, rerender } = renderHook(
      ({ activeSessionId, entries }: {
        activeSessionId: string | null
        entries: SessionEntry[]
      }) => useSessionSignals({ activeSessionId, entries, beginSessionRunNavigation: () => onSessionRunStarted }),
      {
        initialProps: {
          activeSessionId: 'session-1' as string | null,
          entries: [] as SessionEntry[],
        },
      },
    )

    act(() => result.current.armSessionRunNavigation('session-1', 0))
    rerender({ activeSessionId: 'session-2', entries: [] })
    rerender({
      activeSessionId: 'session-1',
      entries: [sessionEntry(1, [{ kind: 'run_target', run_id: 'run-after-switch' }])],
    })

    expect(onSessionRunStarted).not.toHaveBeenCalled()
  })

  it('expires a pending navigation that never receives a run target', () => {
    vi.useFakeTimers()
    vi.setSystemTime(new Date('2026-08-25T00:00:00Z'))
    const onSessionRunStarted = vi.fn()
    const { result, rerender } = renderHook(
      ({ entries }: { entries: SessionEntry[] }) => useSessionSignals({
        activeSessionId: 'session-1',
        entries,
        beginSessionRunNavigation: () => onSessionRunStarted,
      }),
      { initialProps: { entries: [] as SessionEntry[] } },
    )

    act(() => result.current.armSessionRunNavigation('session-1', 0))
    act(() => vi.advanceTimersByTime(2 * 60 * 1000))
    rerender({
      entries: [sessionEntry(1, [{ kind: 'run_target', run_id: 'late-run' }])],
    })

    expect(onSessionRunStarted).not.toHaveBeenCalled()
  })
})
