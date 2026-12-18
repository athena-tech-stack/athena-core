import { fireEvent, render, screen } from '@testing-library/react'
import { describe, expect, it, vi } from 'vitest'

import PanelResizeHandle from '../PanelResizeHandle'
import { useResizablePanel } from '@/hooks/useResizablePanel'

describe('PanelResizeHandle', () => {
  it('keeps a drag above iframes and removes the shield on release or unmount', () => {
    function Panel() {
      const { width, isResizing, startResizing } = useResizablePanel({
        minWidth: 200, maxWidth: 600, initialWidth: 300, direction: 'ltr',
      })
      return <>
        <iframe title="Inspector" />
        <output aria-label="Panel width">{width}</output>
        <PanelResizeHandle side="right" isResizing={isResizing} onMouseDown={startResizing} />
      </>
    }
    const { unmount } = render(<Panel />)
    const frame = screen.getByTitle('Inspector')
    expect(document.querySelector('[data-panel-resize-shield]')).toBeNull()
    fireEvent.mouseDown(screen.getByRole('separator'))
    const shield = document.querySelector('[data-panel-resize-shield]')!
    expect(shield.parentElement).toBe(document.body)
    fireEvent.mouseMove(shield, { clientX: 450 })
    expect(screen.getByLabelText('Panel width')).toHaveTextContent('450')
    fireEvent.mouseUp(shield, { clientX: 450 })
    expect(document.querySelector('[data-panel-resize-shield]')).toBeNull()
    fireEvent.mouseMove(document, { clientX: 500 })
    expect(screen.getByLabelText('Panel width')).toHaveTextContent('450')
    expect(screen.getByTitle('Inspector')).toBe(frame)
    fireEvent.mouseDown(screen.getByRole('separator'))
    unmount()
    expect(document.querySelector('[data-panel-resize-shield]')).toBeNull()
    expect(document.body.style.cursor).toBe('')
  })

  it('renders a vertical separator with a grab cursor', () => {
    render(<PanelResizeHandle side="left" onMouseDown={vi.fn()} />)

    const handle = screen.getByRole('separator')
    expect(handle).toHaveAttribute('aria-orientation', 'vertical')
    expect(handle).toHaveClass('cursor-ew-resize')
  })

  it('anchors to the requested edge', () => {
    const { rerender } = render(<PanelResizeHandle side="left" onMouseDown={vi.fn()} />)
    expect(screen.getByRole('separator')).toHaveClass('left-0')

    rerender(<PanelResizeHandle side="right" onMouseDown={vi.fn()} />)
    expect(screen.getByRole('separator')).toHaveClass('right-0')
  })

  it('applies the gold dragging treatment while resizing', () => {
    const { container } = render(
      <PanelResizeHandle side="left" isResizing onMouseDown={vi.fn()} />,
    )

    // Both the hairline and the grabber pill turn solid gold during a drag.
    expect(container.querySelectorAll('.bg-athena-500')).toHaveLength(2)
  })

  it('fires onMouseDown when the handle is pressed', () => {
    const onMouseDown = vi.fn()
    render(<PanelResizeHandle side="right" onMouseDown={onMouseDown} />)

    fireEvent.mouseDown(screen.getByRole('separator'))
    expect(onMouseDown).toHaveBeenCalledTimes(1)
  })
})
