import { useState, useCallback, useEffect } from 'react'
import { useModalPresence } from '@/components/ui/useModalPresence'
import { useResizablePanel } from './useResizablePanel'

export const AGENT_PANEL_TRANSITION_MS = 200
export const AGENT_PANEL_WIDTH_STORAGE_KEY = 'athena:agent-panel-width'

interface UseAgentPanelOptions {
  initialOpen?: boolean
  initialWidth?: number
  minWidth?: number
  maxWidth?: number
}

interface UseAgentPanelReturn {
  showAgent: boolean
  isAgentMounted: boolean
  agentPanelWidth: number
  isResizing: boolean
  rightOffset: number
  toggleAgentPanel: () => void
  closeAgentPanel: () => void
  openAgentPanel: () => void
  startResizing: () => void
}

export function useAgentPanel(options: UseAgentPanelOptions = {}): UseAgentPanelReturn {
  const [viewportWidth, setViewportWidth] = useState(() => window.innerWidth)
  useEffect(() => {
    const handleResize = () => setViewportWidth(window.innerWidth)
    window.addEventListener('resize', handleResize)
    return () => window.removeEventListener('resize', handleResize)
  }, [])

  const {
    initialOpen = false,
    initialWidth = Math.round(viewportWidth * 0.25),
    minWidth = 320,
    maxWidth = Math.max(minWidth, Math.round(viewportWidth * 0.5)),
  } = options

  const [showAgent, setShowAgent] = useState(initialOpen)
  const { isMounted: isAgentMounted } = useModalPresence(
    showAgent,
    undefined,
    AGENT_PANEL_TRANSITION_MS,
  )

  const { width: agentPanelWidth, isResizing, startResizing } = useResizablePanel({
    minWidth,
    maxWidth,
    initialWidth,
    direction: 'rtl',
    persistKey: AGENT_PANEL_WIDTH_STORAGE_KEY,
  })

  const closeAgentPanel = useCallback(() => {
    setShowAgent(false)
  }, [])

  const openAgentPanel = useCallback(() => {
    setShowAgent(true)
  }, [])

  const toggleAgentPanel = useCallback(() => {
    setShowAgent(open => !open)
  }, [])

  const rightOffset = showAgent ? agentPanelWidth : 0

  return {
    showAgent,
    isAgentMounted,
    agentPanelWidth,
    isResizing,
    rightOffset,
    toggleAgentPanel,
    closeAgentPanel,
    openAgentPanel,
    startResizing,
  }
}
