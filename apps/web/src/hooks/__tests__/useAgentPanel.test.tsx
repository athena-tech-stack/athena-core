import { act, cleanup, fireEvent, renderHook } from '@testing-library/react'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'

import {
  AGENT_PANEL_TRANSITION_MS,
  AGENT_PANEL_WIDTH_STORAGE_KEY,
  useAgentPanel,
} from '../useAgentPanel'

describe('useAgentPanel', () => {
  beforeEach(() => {
    localStorage.clear()
    vi.useFakeTimers()
  })

  afterEach(() => {
    cleanup()
    vi.useRealTimers()
    vi.restoreAllMocks()
  })

  it('can hydrate an already-addressed agent surface as open', () => {
    const { result } = renderHook(() => useAgentPanel({ initialOpen: true, initialWidth: 420 }))

    expect(result.current.showAgent).toBe(true)
    expect(result.current.isAgentMounted).toBe(true)
    expect(result.current.rightOffset).toBe(420)
  })

  it('opens the drawer and reserves its space together', () => {
    const { result } = renderHook(() => useAgentPanel({ initialWidth: 420 }))

    expect(result.current.isAgentMounted).toBe(false)
    expect(result.current.rightOffset).toBe(0)

    act(() => result.current.openAgentPanel())

    expect(result.current.showAgent).toBe(true)
    expect(result.current.isAgentMounted).toBe(true)
    expect(result.current.rightOffset).toBe(420)
  })

  it('releases layout space when closing starts and retains content until the exit finishes', () => {
    const { result } = renderHook(() => useAgentPanel({ initialOpen: true }))

    act(() => result.current.closeAgentPanel())

    expect(result.current.showAgent).toBe(false)
    expect(result.current.rightOffset).toBe(0)
    expect(result.current.isAgentMounted).toBe(true)

    act(() => vi.advanceTimersByTime(AGENT_PANEL_TRANSITION_MS - 1))
    expect(result.current.isAgentMounted).toBe(true)

    act(() => vi.advanceTimersByTime(1))
    expect(result.current.isAgentMounted).toBe(false)
  })

  it('reverses a closing drawer without letting the previous exit unmount it', () => {
    const { result } = renderHook(() => useAgentPanel({ initialOpen: true, initialWidth: 420 }))

    act(() => result.current.toggleAgentPanel())
    act(() => vi.advanceTimersByTime(AGENT_PANEL_TRANSITION_MS / 2))
    act(() => result.current.toggleAgentPanel())
    act(() => vi.advanceTimersByTime(AGENT_PANEL_TRANSITION_MS * 2))

    expect(result.current.showAgent).toBe(true)
    expect(result.current.isAgentMounted).toBe(true)
    expect(result.current.rightOffset).toBe(420)
  })

  it('cancels a pending exit when the panel owner unmounts', () => {
    const { result, unmount } = renderHook(() => useAgentPanel({ initialOpen: true }))

    act(() => result.current.closeAgentPanel())
    expect(vi.getTimerCount()).toBe(1)

    unmount()
    expect(vi.getTimerCount()).toBe(0)
  })

  it('does not retain exiting content for an animation when reduced motion is requested', () => {
    const mediaQuery = window.matchMedia('(prefers-reduced-motion: reduce)')
    vi.spyOn(window, 'matchMedia').mockReturnValue({ ...mediaQuery, matches: true })
    const { result } = renderHook(() => useAgentPanel({ initialOpen: true }))

    act(() => result.current.closeAgentPanel())
    act(() => vi.advanceTimersByTime(0))

    expect(result.current.rightOffset).toBe(0)
    expect(result.current.isAgentMounted).toBe(false)
  })

  it('persists and restores the resized width across remounts', () => {
    Object.defineProperty(window, 'innerWidth', { configurable: true, value: 1200 })
    const first = renderHook(() => useAgentPanel({ initialOpen: true }))

    act(() => first.result.current.startResizing())
    fireEvent.mouseMove(document, { clientX: 680 })
    fireEvent.mouseUp(document, { clientX: 680 })
    expect(first.result.current.agentPanelWidth).toBe(520)
    expect(localStorage.getItem(AGENT_PANEL_WIDTH_STORAGE_KEY)).toBe('520')

    first.unmount()

    const second = renderHook(() => useAgentPanel({ initialOpen: true }))
    expect(second.result.current.agentPanelWidth).toBe(520)
    expect(second.result.current.rightOffset).toBe(520)
  })

  it('allows resizing up to 50% of viewport width and clamps when the viewport shrinks', () => {
    Object.defineProperty(window, 'innerWidth', { configurable: true, value: 2000 })
    const { result } = renderHook(() => useAgentPanel({ initialOpen: true }))

    act(() => result.current.startResizing())
    fireEvent.mouseMove(document, { clientX: 800 })
    fireEvent.mouseUp(document, { clientX: 800 })
    expect(result.current.agentPanelWidth).toBe(1000)

    act(() => {
      Object.defineProperty(window, 'innerWidth', { configurable: true, value: 1200 })
      window.dispatchEvent(new Event('resize'))
    })
    expect(result.current.agentPanelWidth).toBe(600)
    expect(result.current.rightOffset).toBe(600)
  })
})
