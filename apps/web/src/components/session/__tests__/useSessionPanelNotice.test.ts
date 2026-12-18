import { act, renderHook } from '@testing-library/react'
import { afterEach, describe, expect, it, vi } from 'vitest'

import type { SessionEntry } from '@/types'
import { useSessionPanelNotice } from '../useSessionPanelNotice'

function entry(seq: number): SessionEntry {
  return {
    id: `entry-${seq}`,
    transcript_id: 'transcript-1',
    seq,
    kind: 'assistant_text',
    display_text: null,
    output: null,
    signals: [],
    created_at: '2026-08-05T00:00:00Z',
  }
}

describe('useSessionPanelNotice', () => {
  afterEach(() => {
    vi.useRealTimers()
  })

  it('expires a notice after five seconds', () => {
    vi.useFakeTimers()
    const { result } = renderHook(() => useSessionPanelNotice({
      activeSessionId: 'session-1',
      activeTranscriptId: 'transcript-1',
      entries: [],
    }))

    act(() => {
      result.current.showSessionNotice(
        'session-1',
        'transcript-1',
        'Temporary feedback',
      )
    })
    expect(result.current.activeSessionNotice?.content).toBe('Temporary feedback')

    act(() => vi.advanceTimersByTime(4999))
    expect(result.current.activeSessionNotice).not.toBeNull()
    act(() => vi.advanceTimersByTime(1))
    expect(result.current.activeSessionNotice).toBeNull()
  })

  it('shows a transcript notice only in its owning session and transcript', () => {
    const { result, rerender } = renderHook(
      ({ sessionId, transcriptId }) => useSessionPanelNotice({
        activeSessionId: sessionId,
        activeTranscriptId: transcriptId,
        entries: [],
      }),
      {
        initialProps: {
          sessionId: 'session-1',
          transcriptId: 'transcript-1',
        },
      },
    )
    act(() => {
      result.current.showSessionNotice(
        'session-1',
        'transcript-1',
        'Scoped feedback',
      )
    })

    rerender({ sessionId: 'session-1', transcriptId: 'transcript-2' })
    expect(result.current.activeSessionNotice).toBeNull()
    rerender({ sessionId: 'session-2', transcriptId: 'transcript-1' })
    expect(result.current.activeSessionNotice).toBeNull()
    rerender({ sessionId: 'session-1', transcriptId: 'transcript-1' })
    expect(result.current.activeSessionNotice?.content).toBe('Scoped feedback')
  })

  it('dismisses a transcript notice when later durable history arrives', () => {
    const { result, rerender } = renderHook(
      ({ entries }) => useSessionPanelNotice({
        activeSessionId: 'session-1',
        activeTranscriptId: 'transcript-1',
        entries,
      }),
      { initialProps: { entries: [entry(4)] } },
    )
    act(() => {
      result.current.showSessionNotice(
        'session-1',
        'transcript-1',
        'Waiting for durable history',
      )
    })

    rerender({ entries: [entry(4)] })
    expect(result.current.activeSessionNotice).not.toBeNull()
    rerender({ entries: [entry(4), entry(5)] })
    expect(result.current.activeSessionNotice).toBeNull()
  })
})
