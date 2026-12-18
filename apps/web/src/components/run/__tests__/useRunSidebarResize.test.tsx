import { SurfaceActivityProvider } from '@/context/SurfaceActivityContext'
import { type ReactNode } from 'react'
import { act, fireEvent, renderHook } from '@testing-library/react'

import { useRunSidebarResize } from '../useRunSidebarResize'

describe('useRunSidebarResize', () => {
  beforeEach(() => {
    localStorage.clear()
    document.body.style.cursor = ''
    document.body.style.userSelect = ''
    document.body.style.pointerEvents = ''
    document.documentElement.style.pointerEvents = ''
  })

  it('uses the default for invalid storage and clamps valid storage', () => {
    localStorage.setItem('athena:sidebar-width', 'invalid')
    const invalid = renderHook(() => useRunSidebarResize())
    expect(invalid.result.current.sidebarWidth).toBe(375)
    invalid.unmount()

    localStorage.setItem('athena:sidebar-width', '900')
    const clamped = renderHook(() => useRunSidebarResize())
    expect(clamped.result.current.sidebarWidth).toBe(600)
  })

  it('releases document drag state when its surface becomes inactive', () => {
    let active = true
    const { result, rerender } = renderHook(() => useRunSidebarResize(), {
      wrapper: ({ children }: { children: ReactNode }) => <SurfaceActivityProvider active={active}>{children}</SurfaceActivityProvider>,
    })
    act(() => result.current.handleResizeStart())
    fireEvent.mouseMove(document, { clientX: 450 })
    active = false
    rerender()
    expect(result.current.isResizing).toBe(false)
    expect(document.documentElement.style.pointerEvents).toBe('')
    expect(document.body.style.cursor).toBe('')
    fireEvent.mouseMove(document, { clientX: 550 })
    expect(result.current.sidebarWidth).toBe(450)
  })

  it('owns the drag lifecycle and persists the final width', () => {
    const { result } = renderHook(() => useRunSidebarResize())

    act(() => result.current.handleResizeStart())
    expect(result.current.isResizing).toBe(true)
    expect(document.body.style.cursor).toBe('col-resize')
    expect(document.body.style.userSelect).toBe('none')
    expect(document.documentElement.style.pointerEvents).toBe('none')
    expect(document.body.style.pointerEvents).toBe('auto')

    fireEvent.mouseMove(document, { clientX: 125 })
    expect(result.current.sidebarWidth).toBe(280)
    fireEvent.mouseMove(document, { clientX: 480 })
    expect(result.current.sidebarWidth).toBe(480)

    fireEvent.mouseUp(document)
    expect(result.current.isResizing).toBe(false)
    expect(localStorage.getItem('athena:sidebar-width')).toBe('480')
    expect(document.body.style.cursor).toBe('')
    expect(document.body.style.userSelect).toBe('')
    expect(document.documentElement.style.pointerEvents).toBe('')
    expect(document.body.style.pointerEvents).toBe('')
  })
})
