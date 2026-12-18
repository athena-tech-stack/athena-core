import { useSurfaceActive } from '@/context/SurfaceActivityContext'
import type { MouseEvent as ReactMouseEvent } from 'react'
import { createPortal } from 'react-dom'

interface PanelResizeHandleProps {
  /** Which edge of the parent panel the handle sits on. */
  side: 'left' | 'right'
  /** Highlight the handle while an active drag is in progress. */
  isResizing?: boolean
  onMouseDown: (e: ReactMouseEvent) => void
  className?: string
}

/**
 * Draggable panel edge with a centered grabber pill.
 *
 * The hit area hugs the panel's own border (extending inward, never floating
 * out into the neighbouring content) and the visible pill is centered on that
 * border. The handle owns `preventDefault` on mousedown so a drag never starts
 * a text selection on the page behind it — every consumer gets that for free.
 */
export default function PanelResizeHandle({
  side,
  isResizing = false,
  onMouseDown,
  className = '',
}: PanelResizeHandleProps) {
  const active = useSurfaceActive()
  const atEdge = side === 'left' ? 'left-0' : 'right-0'
  const pillNudge = side === 'left' ? '-translate-x-1/2' : 'translate-x-1/2'

  return (
    <>
      <div
        role="separator"
        aria-orientation="vertical"
        onMouseDown={(e) => {
          // Stop the browser from anchoring a text selection on the content
          // behind the handle when a drag begins.
          e.preventDefault()
          onMouseDown(e)
        }}
        className={`group absolute top-0 z-20 h-full w-2 cursor-ew-resize ${atEdge} ${className}`}
      >
        {/* Edge tint on hover / drag — the panel's own border carries the line at rest */}
        <div
          className={`absolute inset-y-0 w-px transition-colors ${atEdge} ${
            isResizing ? 'bg-athena-500' : 'bg-transparent group-hover:bg-athena-500/50'
          }`}
        />
        {/* Grabber pill, centered on the panel edge */}
        <div
          className={`absolute top-1/2 h-8 w-[3px] -translate-y-1/2 rounded-full transition-colors ${atEdge} ${pillNudge} ${
            isResizing ? 'bg-athena-500' : 'bg-line-hover group-hover:bg-athena-500/70'
          }`}
        />
      </div>
      {active && isResizing ? createPortal(
        // Keep mouse events in this document when dragging across inspector iframes.
        // The existing resize owner handles movement and release through document listeners.
        <div
          aria-hidden="true"
          data-panel-resize-shield=""
          className="fixed inset-0 z-[2147483647] cursor-ew-resize select-none"
        />,
        document.body,
      ) : null}
    </>
  )
}
