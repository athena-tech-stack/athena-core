import { useState, useEffect, useCallback } from 'react'

interface UseResizablePanelOptions {
  minWidth: number
  maxWidth: number
  initialWidth: number
  direction: 'ltr' | 'rtl' // ltr: width = e.clientX, rtl: width = window.innerWidth - e.clientX
  persistKey?: string // localStorage key for persistence
}

interface UseResizablePanelReturn {
  width: number
  isResizing: boolean
  startResizing: () => void
}

export function useResizablePanel({
  minWidth,
  maxWidth,
  initialWidth,
  direction,
  persistKey,
}: UseResizablePanelOptions): UseResizablePanelReturn {
  const [width, setWidth] = useState(() => {
    if (persistKey) {
      try {
        const saved = localStorage.getItem(persistKey)
        if (saved) {
          const parsed = parseInt(saved, 10)
          if (!isNaN(parsed)) return Math.max(minWidth, Math.min(maxWidth, parsed))
        }
      } catch {
        // Storage can be unavailable in restricted contexts; fall back to clamped initial width.
      }
    }
    return Math.max(minWidth, Math.min(maxWidth, initialWidth))
  })
  const [isResizing, setIsResizing] = useState(false)

  const startResizing = useCallback(() => setIsResizing(true), [])

  useEffect(() => {
    if (!isResizing) return

    const handleMouseMove = (e: MouseEvent) => {
      const rawWidth = direction === 'ltr' ? e.clientX : window.innerWidth - e.clientX
      const clamped = Math.max(minWidth, Math.min(maxWidth, rawWidth))
      setWidth(clamped)
    }

    const handleMouseUp = (e: MouseEvent) => {
      setIsResizing(false)
      if (persistKey) {
        const rawWidth = direction === 'ltr' ? e.clientX : window.innerWidth - e.clientX
        const clamped = Math.max(minWidth, Math.min(maxWidth, rawWidth))
        try {
          localStorage.setItem(persistKey, String(clamped))
        } catch {
          // Persisting panel width is best-effort when browser storage is unavailable.
        }
      }
    }

    document.body.style.cursor = 'col-resize'
    document.body.style.userSelect = 'none'

    document.addEventListener('mousemove', handleMouseMove)
    document.addEventListener('mouseup', handleMouseUp)

    return () => {
      document.body.style.cursor = ''
      document.body.style.userSelect = ''
      document.removeEventListener('mousemove', handleMouseMove)
      document.removeEventListener('mouseup', handleMouseUp)
    }
  }, [isResizing, minWidth, maxWidth, direction, persistKey])

  return {
    width: Math.max(minWidth, Math.min(maxWidth, width)),
    isResizing,
    startResizing,
  }
}
