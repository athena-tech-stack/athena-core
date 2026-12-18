/* eslint-disable react-refresh/only-export-components */
import { createContext, useContext, useState, useCallback, useMemo, type ReactNode } from 'react'
import {
  attachmentIdentityKey,
  type Attachment,
} from '@/types/attachments'

type AttachmentScopeMap = Record<string, Attachment[]>

function makeScopeKey(sessionId: string | null | undefined, transcriptId: string | null | undefined): string | null {
  if (!sessionId || !transcriptId) return null
  return `${sessionId}\u0000${transcriptId}`
}

function withUpdatedScopeAttachments(
  current: AttachmentScopeMap,
  scopeKey: string | null,
  updater: (attachments: Attachment[]) => Attachment[],
): AttachmentScopeMap {
  if (!scopeKey) return current
  const previous = current[scopeKey] ?? []
  const next = updater(previous)
  if (next === previous) return current
  if (next.length === 0) {
    if (!(scopeKey in current)) return current
    const nextScopes = { ...current }
    delete nextScopes[scopeKey]
    return nextScopes
  }
  return { ...current, [scopeKey]: next }
}

interface AgentAttachmentContextValue {
  canAttach: boolean
  attachments: Attachment[]
  addAttachment: (attachment: Attachment) => void
  removeAttachment: (attachment: Attachment) => void
  isAttached: (attachment: Attachment) => boolean
  clearAttachments: () => void
  clearAttachmentsForScope: (sessionId: string, transcriptId: string) => void
}

const AgentAttachmentContext = createContext<AgentAttachmentContextValue | null>(null)

export function AgentAttachmentProvider({
  children,
  sessionId = null,
  transcriptId = null,
}: {
  children: ReactNode
  sessionId?: string | null
  transcriptId?: string | null
}) {
  const [attachmentsByScope, setAttachmentsByScope] = useState<AttachmentScopeMap>({})
  const currentScopeKey = useMemo(
    () => makeScopeKey(sessionId, transcriptId),
    [sessionId, transcriptId],
  )
  const attachments = useMemo(
    () => (currentScopeKey ? attachmentsByScope[currentScopeKey] ?? [] : []),
    [attachmentsByScope, currentScopeKey],
  )
  const canAttach = currentScopeKey !== null

  const addAttachment = useCallback((attachment: Attachment) => {
    if (!currentScopeKey) return
    const identityKey = attachmentIdentityKey(attachment)

    setAttachmentsByScope(prev => withUpdatedScopeAttachments(prev, currentScopeKey, (currentAttachments) => {
      const exists = currentAttachments.some(
        existingAttachment => attachmentIdentityKey(existingAttachment) === identityKey,
      )
      if (exists) {
        return currentAttachments
      }
      return [...currentAttachments, attachment]
    }))
  }, [currentScopeKey])

  const removeAttachment = useCallback((attachment: Attachment) => {
    const identityKey = attachmentIdentityKey(attachment)
    setAttachmentsByScope(prev => withUpdatedScopeAttachments(
      prev,
      currentScopeKey,
      attachmentsForScope => attachmentsForScope.filter(
        candidate => attachmentIdentityKey(candidate) !== identityKey,
      ),
    ))
  }, [currentScopeKey])

  const isAttached = useCallback((attachment: Attachment) => {
    const identityKey = attachmentIdentityKey(attachment)
    return attachments.some(candidate => attachmentIdentityKey(candidate) === identityKey)
  }, [attachments])

  const clearAttachments = useCallback(() => {
    setAttachmentsByScope(prev => withUpdatedScopeAttachments(prev, currentScopeKey, () => []))
  }, [currentScopeKey])

  const clearAttachmentsForScope = useCallback((scopeSessionId: string, scopeTranscriptId: string) => {
    setAttachmentsByScope(prev => withUpdatedScopeAttachments(
      prev,
      makeScopeKey(scopeSessionId, scopeTranscriptId),
      () => [],
    ))
  }, [])

  return (
    <AgentAttachmentContext.Provider value={useMemo(() => ({
      canAttach,
      attachments,
      addAttachment,
      removeAttachment,
      isAttached,
      clearAttachments,
      clearAttachmentsForScope,
    }), [
      addAttachment,
      attachments,
      canAttach,
      clearAttachments,
      clearAttachmentsForScope,
      isAttached,
      removeAttachment,
    ])}>
      {children}
    </AgentAttachmentContext.Provider>
  )
}

export function useAgentAttachments() {
  const context = useContext(AgentAttachmentContext)
  if (!context) {
    throw new Error('useAgentAttachments must be used within an AgentAttachmentProvider')
  }
  return context
}

// Helper to check if context is available (for components that might be outside the provider)
export function useAgentAttachmentsOptional() {
  return useContext(AgentAttachmentContext)
}
