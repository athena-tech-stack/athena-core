import { act, render, screen } from '@testing-library/react'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import RotatingTitle, { ROTATING_TITLE_INTERVAL_MS } from '../RotatingTitle'

const originalVisibilityStateDescriptor = Object.getOwnPropertyDescriptor(document, 'visibilityState')
const originalHiddenDescriptor = Object.getOwnPropertyDescriptor(document, 'hidden')

function setDocumentVisibility(state: 'hidden' | 'visible') {
  Object.defineProperty(document, 'visibilityState', {
    configurable: true,
    get: () => state,
  })

  Object.defineProperty(document, 'hidden', {
    configurable: true,
    get: () => state === 'hidden',
  })

  document.dispatchEvent(new Event('visibilitychange'))
}

describe('RotatingTitle', () => {
  beforeEach(() => {
    vi.useFakeTimers()
    setDocumentVisibility('visible')
  })

  afterEach(() => {
    if (originalVisibilityStateDescriptor) {
      Object.defineProperty(document, 'visibilityState', originalVisibilityStateDescriptor)
    } else {
      Object.defineProperty(document, 'visibilityState', {
        configurable: true,
        get: () => 'visible',
      })
    }
    if (originalHiddenDescriptor) {
      Object.defineProperty(document, 'hidden', originalHiddenDescriptor)
    } else {
      Object.defineProperty(document, 'hidden', {
        configurable: true,
        get: () => false,
      })
    }
    vi.clearAllTimers()
    vi.useRealTimers()
  })

  it('rotates once after the visible interval elapses', () => {
    render(<RotatingTitle />)
    const cube = screen.getByTestId('rotating-title-cube')

    expect(cube).toHaveStyle({ transform: 'rotateX(0deg)' })

    act(() => {
      vi.advanceTimersByTime(ROTATING_TITLE_INTERVAL_MS)
    })

    expect(cube).toHaveStyle({ transform: 'rotateX(90deg)' })
  })

  it('pauses while hidden and resumes a fresh interval when visible again', () => {
    render(<RotatingTitle />)
    const cube = screen.getByTestId('rotating-title-cube')

    act(() => {
      vi.advanceTimersByTime(ROTATING_TITLE_INTERVAL_MS)
    })
    expect(cube).toHaveStyle({ transform: 'rotateX(90deg)' })

    act(() => {
      setDocumentVisibility('hidden')
      vi.advanceTimersByTime(ROTATING_TITLE_INTERVAL_MS * 3)
    })
    expect(cube).toHaveStyle({ transform: 'rotateX(90deg)' })

    act(() => {
      setDocumentVisibility('visible')
    })
    expect(cube).toHaveStyle({ transform: 'rotateX(90deg)' })

    act(() => {
      vi.advanceTimersByTime(ROTATING_TITLE_INTERVAL_MS - 1)
    })
    expect(cube).toHaveStyle({ transform: 'rotateX(90deg)' })

    act(() => {
      vi.advanceTimersByTime(1)
    })
    expect(cube).toHaveStyle({ transform: 'rotateX(180deg)' })
  })

  it('clears the pending timer on unmount', () => {
    const view = render(<RotatingTitle />)

    expect(vi.getTimerCount()).toBeGreaterThan(0)

    view.unmount()

    expect(vi.getTimerCount()).toBe(0)
  })
})
