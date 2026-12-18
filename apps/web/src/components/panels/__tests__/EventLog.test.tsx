import { fireEvent, render, screen } from '@testing-library/react'
import { afterEach, describe, expect, it, vi } from 'vitest'

import EventLog from '../EventLog'
import type { Event } from '@/types'

describe('EventLog', () => {
  afterEach(() => {
    vi.restoreAllMocks()
  })

  it('uses the shared compact empty state', () => {
    render(<EventLog events={[]} />)

    expect(screen.getByRole('heading', { name: 'No events yet', level: 3 })).toBeInTheDocument()
    expect(screen.getByText('Events will appear here as the run progresses')).toBeInTheDocument()
  })

  it('keeps pending history distinct from a loaded empty history', () => {
    const { rerender } = render(<EventLog events={[]} isLoading />)

    expect(screen.getByRole('status', { name: 'Loading run events' })).toBeInTheDocument()
    expect(screen.queryByText('No events yet')).not.toBeInTheDocument()

    rerender(<EventLog events={[]} isLoading={false} />)
    expect(screen.getByText('No events yet')).toBeInTheDocument()
  })

  it('offers a retry when the first event-history page is unavailable', () => {
    const onRetry = vi.fn()
    render(<EventLog events={[]} isUnavailable onRetry={onRetry} />)

    expect(screen.getByRole('heading', { name: 'Run events unavailable' })).toBeInTheDocument()
    expect(screen.queryByText('No events yet')).not.toBeInTheDocument()
    fireEvent.click(screen.getByRole('button', { name: 'Retry' }))
    expect(onRetry).toHaveBeenCalledOnce()
  })

  it('keeps cached events usable during a background history error', () => {
    render(<EventLog events={[event('1')]} isUnavailable />)

    expect(screen.getByText('Event 1')).toBeInTheDocument()
    expect(screen.queryByText('Run events unavailable')).not.toBeInTheDocument()
  })

  it('renders the canonical server display projection', () => {
    const event: Event = {
      id: '7',
      run_id: 'run-1',
      run_sequence: '3',
      execution_attempt_id: 'attempt-1',
      node_id: 'train',
      event_type: 'log',
      event_name: 'raw-event-name',
      payload: { message: 'raw payload text' },
      created_at: '2026-07-14T12:00:00Z',
      display: {
        summary: 'Training failed',
        severity: 'error',
        detail: 'canonical traceback',
      },
    }

    render(<EventLog events={[event]} />)

    expect(screen.getByText('Training failed')).toBeInTheDocument()
    expect(screen.getByText('#3')).toHaveAttribute('title', 'Event sequence 3')
    expect(screen.queryByText('raw-event-name')).not.toBeInTheDocument()
    expect(screen.queryByText('raw payload text')).not.toBeInTheDocument()

    fireEvent.click(screen.getByText('Training failed'))
    expect(screen.getByText('canonical traceback')).toBeInTheDocument()
  })

  it('opens at the newest event', () => {
    vi.spyOn(HTMLElement.prototype, 'scrollHeight', 'get').mockReturnValue(500)
    vi.spyOn(HTMLElement.prototype, 'clientHeight', 'get').mockReturnValue(100)

    render(<EventLog events={[event('1'), event('2')]} />)

    expect(screen.getByRole('log', { name: 'Run events' }).scrollTop).toBe(500)
  })

  it('preserves the viewport when older events are prepended', () => {
    let scrollHeight = 200
    vi.spyOn(HTMLElement.prototype, 'scrollHeight', 'get').mockImplementation(
      () => scrollHeight,
    )
    vi.spyOn(HTMLElement.prototype, 'clientHeight', 'get').mockReturnValue(100)

    const { rerender } = render(<EventLog events={[event('2'), event('3')]} />)
    const log = screen.getByRole('log', { name: 'Run events' })
    log.scrollTop = 20
    fireEvent.scroll(log)

    scrollHeight = 300
    rerender(<EventLog events={[event('1'), event('2'), event('3')]} />)

    expect(log.scrollTop).toBe(120)
  })

  it('does not double-adjust a viewport the browser already anchored', () => {
    let scrollHeight = 200
    vi.spyOn(HTMLElement.prototype, 'scrollHeight', 'get').mockImplementation(
      () => scrollHeight,
    )
    vi.spyOn(HTMLElement.prototype, 'clientHeight', 'get').mockReturnValue(100)

    const { rerender } = render(<EventLog events={[event('2'), event('3')]} />)
    const log = screen.getByRole('log', { name: 'Run events' })
    log.scrollTop = 20
    fireEvent.scroll(log)

    scrollHeight = 300
    log.scrollTop = 120 // Simulate native scroll anchoring before the React layout effect.
    rerender(<EventLog events={[event('1'), event('2'), event('3')]} />)

    expect(log.scrollTop).toBe(120)
  })

  it('follows new events only while positioned at the bottom', () => {
    let scrollHeight = 200
    vi.spyOn(HTMLElement.prototype, 'scrollHeight', 'get').mockImplementation(
      () => scrollHeight,
    )
    vi.spyOn(HTMLElement.prototype, 'clientHeight', 'get').mockReturnValue(100)

    const { rerender } = render(<EventLog events={[event('1'), event('2')]} />)
    const log = screen.getByRole('log', { name: 'Run events' })

    scrollHeight = 300
    rerender(<EventLog events={[event('1'), event('2'), event('3')]} />)
    expect(log.scrollTop).toBe(300)

    log.scrollTop = 20
    fireEvent.scroll(log)
    scrollHeight = 400
    rerender(<EventLog events={[event('1'), event('2'), event('3'), event('4')]} />)
    expect(log.scrollTop).toBe(20)
  })

  it('preserves scroll position across hidden live updates without snapping to bottom', () => {
    const initial = [event('1'), event('2'), event('3')]
    const { rerender } = render(<EventLog visible events={initial} />)
    const log = screen.getByRole('log', { name: 'Run events' })

    let scrollHeight = 500
    Object.defineProperty(log, 'clientHeight', { configurable: true, get: () => 200 })
    Object.defineProperty(log, 'scrollHeight', { configurable: true, get: () => scrollHeight })

    // User scrolls up away from the newest event.
    log.scrollTop = 120
    fireEvent.scroll(log)

    // Hide overlay (display: none reports 0 height/scrollTop) and receive a live event.
    scrollHeight = 0
    rerender(<EventLog visible={false} events={[...initial, event('4')]} />)

    // Show overlay again; scroll position should remain at 120 instead of jumping to bottom.
    scrollHeight = 620
    rerender(<EventLog visible events={[...initial, event('4')]} />)
    expect(log.scrollTop).toBe(120)
  })
})

function event(id: string): Event {
  return {
    id,
    run_id: 'run-1',
    run_sequence: id,
    execution_attempt_id: null,
    node_id: null,
    event_type: 'log',
    event_name: 'message',
    payload: {},
    created_at: '2026-07-14T12:00:00Z',
    display: {
      summary: `Event ${id}`,
      severity: 'info',
      detail: null,
    },
  }
}
