import { useCallback, useEffect, useRef, useState } from 'react'

import type { SessionEntry } from '@/types'
import { maxSessionEntrySeq } from './useSessionSignals'

export interface SessionPanelNotice {
  id: number
  sessionId: string
  transcriptId: string | null
  anchorSeq: number | null
  content: string
  tone: 'info' | 'error'
}

interface UseSessionPanelNoticeOptions {
  activeSessionId: string | null
  activeTranscriptId: string | null
  entries: SessionEntry[]
}

export function useSessionPanelNotice({
  activeSessionId,
  activeTranscriptId,
  entries,
}: UseSessionPanelNoticeOptions) {
  const [notice, setNotice] = useState<SessionPanelNotice | null>(null)
  const noticeOrdinalRef = useRef(0)

  const showSessionNotice = useCallback((
    sessionId: string,
    transcriptId: string | null,
    content: string,
    tone: SessionPanelNotice['tone'] = 'info',
  ) => {
    noticeOrdinalRef.current += 1
    setNotice({
      id: noticeOrdinalRef.current,
      sessionId,
      transcriptId,
      anchorSeq: transcriptId === activeTranscriptId
        ? maxSessionEntrySeq(entries)
        : null,
      content,
      tone,
    })
  }, [activeTranscriptId, entries])

  const dismissSessionNotice = useCallback(() => {
    setNotice(null)
  }, [])

  const activeSessionNotice = (
    notice !== null
    && notice.sessionId === activeSessionId
    && (notice.transcriptId === null || notice.transcriptId === activeTranscriptId)
  ) ? notice : null

  useEffect(() => {
    if (!notice) return
    const timeout = window.setTimeout(() => {
      setNotice((current) => current?.id === notice.id ? null : current)
    }, 5000)
    return () => window.clearTimeout(timeout)
  }, [notice])

  useEffect(() => {
    if (
      !activeSessionNotice
      || activeSessionNotice.transcriptId === null
      || activeSessionNotice.anchorSeq === null
    ) return
    if (maxSessionEntrySeq(entries) <= activeSessionNotice.anchorSeq) return
    setNotice((current) => current?.id === activeSessionNotice.id ? null : current)
  }, [activeSessionNotice, entries])

  return {
    activeSessionNotice,
    dismissSessionNotice,
    showSessionNotice,
  }
}
