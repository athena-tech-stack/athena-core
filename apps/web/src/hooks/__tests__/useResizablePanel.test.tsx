import { act, fireEvent, renderHook } from '@testing-library/react'

import { useResizablePanel } from '../useResizablePanel'

describe('useResizablePanel', () => {
  beforeEach(() => {
    localStorage.clear()
    document.body.style.cursor = ''
    document.body.style.userSelect = ''
  })

  it('restores and clamps a persisted width', () => {
    localStorage.setItem('panel', '900')

    const { result } = renderHook(() => useResizablePanel({
      minWidth: 200,
      maxWidth: 600,
      initialWidth: 375,
      direction: 'ltr',
      persistKey: 'panel',
    }))

    expect(result.current.width).toBe(600)
  })

  it('falls back to the initial width for invalid persisted data', () => {
    localStorage.setItem('panel', 'not-a-width')

    const { result } = renderHook(() => useResizablePanel({
      minWidth: 200,
      maxWidth: 600,
      initialWidth: 375,
      direction: 'ltr',
      persistKey: 'panel',
    }))

    expect(result.current.width).toBe(375)
  })

  it('resizes left-to-right, persists the clamped result, and restores document styles', () => {
    const { result } = renderHook(() => useResizablePanel({
      minWidth: 200,
      maxWidth: 600,
      initialWidth: 375,
      direction: 'ltr',
      persistKey: 'panel',
    }))

    act(() => result.current.startResizing())
    expect(result.current.isResizing).toBe(true)
    expect(document.body.style.cursor).toBe('col-resize')
    expect(document.body.style.userSelect).toBe('none')

    fireEvent.mouseMove(document, { clientX: 540 })
    expect(result.current.width).toBe(540)

    fireEvent.mouseUp(document, { clientX: 900 })
    expect(result.current.isResizing).toBe(false)
    expect(result.current.width).toBe(540)
    expect(localStorage.getItem('panel')).toBe('600')
    expect(document.body.style.cursor).toBe('')
    expect(document.body.style.userSelect).toBe('')
  })

  it('measures right-to-left panels from the viewport edge', () => {
    Object.defineProperty(window, 'innerWidth', { configurable: true, value: 1000 })
    const { result } = renderHook(() => useResizablePanel({
      minWidth: 200,
      maxWidth: 600,
      initialWidth: 375,
      direction: 'rtl',
    }))

    act(() => result.current.startResizing())
    fireEvent.mouseMove(document, { clientX: 720 })
    expect(result.current.width).toBe(280)
    fireEvent.mouseUp(document, { clientX: 720 })
  })

  it('clamps the fallback initial width to the configured bounds', () => {
    const { result: tooSmall } = renderHook(() => useResizablePanel({
      minWidth: 320,
      maxWidth: 720,
      initialWidth: 180,
      direction: 'rtl',
    }))
    expect(tooSmall.current.width).toBe(320)

    const { result: tooLarge } = renderHook(() => useResizablePanel({
      minWidth: 320,
      maxWidth: 720,
      initialWidth: 960,
      direction: 'rtl',
    }))
    expect(tooLarge.current.width).toBe(720)
  })
})
