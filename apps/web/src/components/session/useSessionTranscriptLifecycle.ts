import { useCallback, type MutableRefObject } from 'react'
import {
  useClearSession,
  useCloseSessionTranscript,
  useResumeSessionTranscript,
} from '@/api/hooks'
import { formatApiErrorMessage } from '@/api/client'
import type { SelectionIntent } from '@/pages/lab/selectionOrder'
import type { CommandOption } from '@/components/agent/CommandOptionDropdown'
import type { SessionSummary, SessionTranscriptSummary } from '@/types'
import { isOptimisticTranscriptId } from './sessionPanelProjections'

export interface UseSessionTranscriptLifecycleOptions {
  labId: string
  activeSession: SessionSummary | null
  activeSessionIsLinked: boolean
  activeTranscript: SessionTranscriptSummary | null
  activeCanonicalTranscriptId: string | null
  resolvedActiveTranscriptId: string | null
  openSessionTranscripts: SessionTranscriptSummary[]
  visibleOpenSessionTranscripts: SessionTranscriptSummary[]
  approvalModeChangesRef: MutableRefObject<Map<string, Promise<void>>>
  selectionOrder: { invalidate: () => void }
  beginSelectionIntent: (sessionId: string) => SelectionIntent & { sessionId: string }
  selectionIsCurrent: (intent: SelectionIntent & { sessionId: string }) => boolean
  setActiveTranscriptId: (transcriptId: string | null) => void
  setOptimisticTranscriptSelection: (
    selection: { sessionId: string; transcriptId: string | null } | null,
  ) => void
  clearTranscriptSelectionOverride: (sessionId?: string) => void
  holdCanonicalTranscriptSelection: (
    intent: SelectionIntent & { sessionId: string },
    transcript: SessionTranscriptSummary,
  ) => void
  hideTranscript: (sessionId: string, transcriptId: string) => void
  unhideTranscript: (sessionId: string, transcriptId: string) => void
  clearLocalTranscriptState: (transcriptId: string) => void
  clearAttachmentsForScope?: (sessionId: string, transcriptId: string) => void
  showSessionNotice: (
    sessionId: string,
    transcriptId: string | null,
    message: string,
    tone: 'error' | 'info',
  ) => void
  resumeSessionTranscript: ReturnType<typeof useResumeSessionTranscript>
  closeSessionTranscript: ReturnType<typeof useCloseSessionTranscript>
  clearSessionMutation: ReturnType<typeof useClearSession>
}

export function useSessionTranscriptLifecycle({
  labId,
  activeSession,
  activeSessionIsLinked,
  activeTranscript,
  activeCanonicalTranscriptId,
  resolvedActiveTranscriptId,
  openSessionTranscripts,
  visibleOpenSessionTranscripts,
  approvalModeChangesRef,
  selectionOrder,
  beginSelectionIntent,
  selectionIsCurrent,
  setActiveTranscriptId,
  setOptimisticTranscriptSelection,
  clearTranscriptSelectionOverride,
  holdCanonicalTranscriptSelection,
  hideTranscript,
  unhideTranscript,
  clearLocalTranscriptState,
  clearAttachmentsForScope,
  showSessionNotice,
  resumeSessionTranscript,
  closeSessionTranscript,
  clearSessionMutation,
}: UseSessionTranscriptLifecycleOptions) {
  const handleResumeAgent = useCallback(
    async (option: CommandOption) => {
      if (!activeSession || activeSessionIsLinked || resumeSessionTranscript.isPending) return
      const openTranscript = openSessionTranscripts.find((transcript) => transcript.id === option.value)
      if (openTranscript) {
        clearTranscriptSelectionOverride(activeSession.id)
        setActiveTranscriptId(openTranscript.id)
        return
      }
      const intent = beginSelectionIntent(activeSession.id)
      try {
        const resumed = await resumeSessionTranscript.mutateAsync({
          labId,
          sessionId: activeSession.id,
          transcriptId: option.value,
          operationId: crypto.randomUUID(),
        })
        unhideTranscript(activeSession.id, resumed.id)
        holdCanonicalTranscriptSelection(intent, resumed)
      } catch (error) {
        showSessionNotice(
          activeSession.id,
          option.value,
          formatApiErrorMessage(error, 'Failed to resume agent.'),
          'error',
        )
      }
    },
    [
      activeSession,
      activeSessionIsLinked,
      beginSelectionIntent,
      clearTranscriptSelectionOverride,
      holdCanonicalTranscriptSelection,
      labId,
      openSessionTranscripts,
      resumeSessionTranscript,
      setActiveTranscriptId,
      showSessionNotice,
      unhideTranscript,
    ],
  )

  const handleCloseAgent = useCallback(
    async (transcriptId: string) => {
      if (!activeSession || activeSessionIsLinked || closeSessionTranscript.isPending) return
      const intent = beginSelectionIntent(activeSession.id)
      const pendingApprovalModeChange = approvalModeChangesRef.current.get(transcriptId)
      if (pendingApprovalModeChange) {
        try {
          await pendingApprovalModeChange
        } catch {
          return
        }
      }
      const visibleTranscripts = visibleOpenSessionTranscripts
      const closedIndex = visibleTranscripts.findIndex((transcript) => transcript.id === transcriptId)
      const remainingTranscripts = visibleTranscripts.filter((transcript) => transcript.id !== transcriptId)
      const nextActiveTranscriptId =
        remainingTranscripts[Math.min(Math.max(closedIndex, 0), remainingTranscripts.length - 1)]?.id ?? null
      const wasActiveTranscript = resolvedActiveTranscriptId === transcriptId
      hideTranscript(activeSession.id, transcriptId)
      const changedSelection = wasActiveTranscript && selectionIsCurrent(intent)
      if (changedSelection) {
        intent.apply(() => {
          if (nextActiveTranscriptId && isOptimisticTranscriptId(nextActiveTranscriptId)) {
            selectionOrder.invalidate()
            setOptimisticTranscriptSelection({
              sessionId: activeSession.id,
              transcriptId: nextActiveTranscriptId,
            })
          } else {
            clearTranscriptSelectionOverride(activeSession.id)
            setActiveTranscriptId(nextActiveTranscriptId)
          }
        })
      }
      try {
        await closeSessionTranscript.mutateAsync({
          labId,
          sessionId: activeSession.id,
          transcriptId,
          operationId: crypto.randomUUID(),
        })
        clearLocalTranscriptState(transcriptId)
        clearAttachmentsForScope?.(activeSession.id, transcriptId)
      } catch (error) {
        unhideTranscript(activeSession.id, transcriptId)
        if (changedSelection && selectionIsCurrent(intent)) {
          clearTranscriptSelectionOverride(activeSession.id)
          setActiveTranscriptId(transcriptId)
        }
        showSessionNotice(
          activeSession.id,
          transcriptId,
          formatApiErrorMessage(error, 'Failed to close agent.'),
          'error',
        )
      }
    },
    [
      activeSession,
      activeSessionIsLinked,
      approvalModeChangesRef,
      beginSelectionIntent,
      clearAttachmentsForScope,
      clearLocalTranscriptState,
      clearTranscriptSelectionOverride,
      closeSessionTranscript,
      hideTranscript,
      labId,
      resolvedActiveTranscriptId,
      selectionIsCurrent,
      selectionOrder,
      setActiveTranscriptId,
      setOptimisticTranscriptSelection,
      showSessionNotice,
      unhideTranscript,
      visibleOpenSessionTranscripts,
    ],
  )

  const handleClearActiveTranscript = useCallback(
    async (session: SessionSummary) => {
      if (!activeCanonicalTranscriptId || !activeTranscript || clearSessionMutation.isPending) return
      const intent = beginSelectionIntent(session.id)
      try {
        const result = await clearSessionMutation.mutateAsync({
          labId,
          sessionId: session.id,
          transcriptId: activeCanonicalTranscriptId,
          operationId: crypto.randomUUID(),
        })
        hideTranscript(session.id, activeCanonicalTranscriptId)
        clearLocalTranscriptState(activeCanonicalTranscriptId)
        clearAttachmentsForScope?.(session.id, activeCanonicalTranscriptId)
        holdCanonicalTranscriptSelection(intent, result.transcript)
      } catch (error) {
        showSessionNotice(
          session.id,
          activeCanonicalTranscriptId,
          formatApiErrorMessage(error, 'Failed to clear agent.'),
          'error',
        )
      }
    },
    [
      activeCanonicalTranscriptId,
      activeTranscript,
      beginSelectionIntent,
      clearAttachmentsForScope,
      clearLocalTranscriptState,
      clearSessionMutation,
      hideTranscript,
      holdCanonicalTranscriptSelection,
      labId,
      showSessionNotice,
    ],
  )

  return {
    handleResumeAgent,
    handleCloseAgent,
    handleClearActiveTranscript,
  }
}
