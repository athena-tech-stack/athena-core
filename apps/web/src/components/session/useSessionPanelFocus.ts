import { useCallback, useEffect, type RefObject } from 'react'

import { focusWithoutScroll } from './sessionPanelProjections'

export function useSessionPanelFocus(
  panelRef: RefObject<HTMLDivElement>,
  activeSessionId: string | undefined,
  activeTranscriptId: string | null,
) {
  const focusInput = useCallback(() => {
    focusWithoutScroll(panelRef.current?.querySelector<HTMLTextAreaElement>('textarea') ?? null)
  }, [panelRef])

  useEffect(() => {
    focusInput()
  }, [activeSessionId, activeTranscriptId, focusInput])

  return focusInput
}
