import { useSurfaceActive } from '@/context/SurfaceActivityContext'
import { useCallback, useEffect, useRef, useState } from 'react'

const DEFAULT_SIDEBAR_WIDTH = 375
const MIN_SIDEBAR_WIDTH = 280
const MAX_SIDEBAR_WIDTH = 600
const SIDEBAR_WIDTH_STORAGE_KEY = 'athena:sidebar-width'

export function useRunSidebarResize() {
  const active = useSurfaceActive()
  const finishResize = useRef<(() => void) | null>(null)
  useEffect(() => {
    if (!active) finishResize.current?.()
    return () => { finishResize.current?.() }
  }, [active])
  const [sidebarWidth, setSidebarWidth] = useState(() => {
    const saved = localStorage.getItem(SIDEBAR_WIDTH_STORAGE_KEY)
    const parsed = saved ? parseInt(saved, 10) : DEFAULT_SIDEBAR_WIDTH
    return Number.isFinite(parsed)
      ? Math.max(MIN_SIDEBAR_WIDTH, Math.min(MAX_SIDEBAR_WIDTH, parsed))
      : DEFAULT_SIDEBAR_WIDTH
  })
  const isDragging = useRef(false)
  const [isResizing, setIsResizing] = useState(false)

  const handleResizeStart = useCallback(() => {
    if (!active) return
    finishResize.current?.()
    isDragging.current = true
    setIsResizing(true)
    document.body.style.cursor = 'col-resize'
    document.body.style.userSelect = 'none'
    document.documentElement.style.pointerEvents = 'none'
    document.body.style.pointerEvents = 'auto'

    const handleMouseMove = (event: MouseEvent) => {
      if (!isDragging.current) return
      event.preventDefault()
      const newWidth = Math.max(MIN_SIDEBAR_WIDTH, Math.min(MAX_SIDEBAR_WIDTH, event.clientX))
      setSidebarWidth(newWidth)
    }

    const handleMouseUp = () => {
      finishResize.current = null
      isDragging.current = false
      setIsResizing(false)
      document.body.style.cursor = ''
      document.body.style.userSelect = ''
      document.documentElement.style.pointerEvents = ''
      document.body.style.pointerEvents = ''
      document.removeEventListener('mousemove', handleMouseMove)
      document.removeEventListener('mouseup', handleMouseUp)
      setSidebarWidth((width) => {
        localStorage.setItem(SIDEBAR_WIDTH_STORAGE_KEY, String(width))
        return width
      })
    }

    finishResize.current = handleMouseUp
    document.addEventListener('mousemove', handleMouseMove)
    document.addEventListener('mouseup', handleMouseUp)
  }, [active])

  return {
    sidebarWidth,
    isResizing,
    handleResizeStart,
  }
}
