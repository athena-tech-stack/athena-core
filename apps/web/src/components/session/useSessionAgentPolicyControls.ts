import { useCallback, useMemo, useRef, useState } from 'react'

import { formatApiErrorMessage } from '@/api/client'
import { useAgentAuthority, useAssignableLabRoles, useUpdateAgentAuthority } from '@/api/hooks/rbac'
import type { CommandOption } from '@/components/agent/CommandOptionDropdown'
import { agentMemoryOptions, toggleMemoryNamespace } from '@/components/agent/memoryPicker'
import { agentRoleOptions, roleOptionValue } from '@/components/agent/rolePicker'
import type { SessionSummary, SessionTranscriptSummary } from '@/types'

interface ApprovalModeMutation {
  mutateAsync: (variables: {
    labId: string
    sessionId: string
    transcriptId: string
    idempotencyKey: string
    approvalMode: SessionTranscriptSummary['approval_mode']
  }) => Promise<unknown>
}

interface MemoryNamespacesMutation {
  mutateAsync: (variables: {
    labId: string
    sessionId: string
    transcriptId: string
    operationId: string
    memoryNamespaces: string[] | null
  }) => Promise<unknown>
}

interface UseSessionAgentPolicyControlsParams {
  labId: string
  activeSession: SessionSummary | null
  activeSessionId: string | null
  activeSessionIsLinked: boolean
  activeTranscript: SessionTranscriptSummary | null
  activeCanonicalTranscriptId: string | null
  labMemoryNamespaces: string[]
  ensureSession: () => Promise<SessionSummary>
  ensureTranscript: (session: SessionSummary) => Promise<SessionTranscriptSummary>
  setSessionTranscriptApprovalMode: ApprovalModeMutation
  setSessionTranscriptMemoryNamespaces: MemoryNamespacesMutation
  showSessionNotice: (
    sessionId: string,
    transcriptId: string | null,
    message: string,
    tone?: 'info' | 'error',
  ) => void
}

export function useSessionAgentPolicyControls({
  labId,
  activeSession,
  activeSessionId,
  activeSessionIsLinked,
  activeTranscript,
  activeCanonicalTranscriptId,
  labMemoryNamespaces,
  ensureSession,
  ensureTranscript,
  setSessionTranscriptApprovalMode,
  setSessionTranscriptMemoryNamespaces,
  showSessionNotice,
}: UseSessionAgentPolicyControlsParams) {
  const [pendingMemoryNamespacesByTranscript, setPendingMemoryNamespacesByTranscript] = useState<
    Record<string, string[] | null>
  >({})
  const pendingMemoryNamespacesRef = useRef<Record<string, string[] | null>>({})
  const memoryChangesRef = useRef(new Map<string, Promise<void>>())
  const approvalModeChangesRef = useRef<Map<string, Promise<void>>>(new Map())

  const handleApprovalModeChange = useCallback(
    (approvalMode: SessionTranscriptSummary['approval_mode']): void => {
      if (!activeSession || activeSessionIsLinked || !activeCanonicalTranscriptId || !activeTranscript?.is_open) {
        return
      }
      if (activeTranscript.approval_mode === approvalMode) {
        return
      }

      const sessionId = activeSession.id
      const transcriptId = activeCanonicalTranscriptId
      const previousChange = approvalModeChangesRef.current.get(transcriptId)
      const change = (previousChange ? previousChange.catch(() => undefined) : Promise.resolve())
        .then(() =>
          setSessionTranscriptApprovalMode.mutateAsync({
            labId,
            sessionId,
            transcriptId,
            idempotencyKey: crypto.randomUUID(),
            approvalMode,
          }),
        )
        .then(() => undefined)
        .catch((error) => {
          showSessionNotice(
            sessionId,
            transcriptId,
            formatApiErrorMessage(error, 'Could not change Agent permission mode.'),
            'error',
          )
          throw error
        })

      approvalModeChangesRef.current.set(transcriptId, change)
      void change
        .finally(() => {
          if (approvalModeChangesRef.current.get(transcriptId) === change) {
            approvalModeChangesRef.current.delete(transcriptId)
          }
        })
        .catch(() => undefined)
    },
    [
      activeCanonicalTranscriptId,
      activeSession,
      activeSessionIsLinked,
      activeTranscript,
      labId,
      setSessionTranscriptApprovalMode,
      showSessionNotice,
    ],
  )

  const assignableLabRolesQuery = useAssignableLabRoles(labId, Boolean(labId) && !activeSessionIsLinked)
  const updateAgentAuthority = useUpdateAgentAuthority(labId)

  const { data: authority } = useAgentAuthority(
    labId,
    activeSession?.id ?? null,
    activeSessionIsLinked ? null : activeCanonicalTranscriptId,
  )
  const newAgent = !activeTranscript && !activeSession?.open_transcript_id
  const roleCommandOptions = useMemo(
    () => agentRoleOptions(assignableLabRolesQuery.data, authority, newAgent),
    [assignableLabRolesQuery.data, authority, newAgent],
  )

  const handleSelectAgentRole = useCallback(
    async (option: CommandOption) => {
      if (activeSessionIsLinked || option.current) return
      const role = assignableLabRolesQuery.data?.roles.find(
        (item) => item.assignable && roleOptionValue(item.role) === option.value,
      )
      if (option.value !== 'owner' && !role) return
      const nextAuthority = role ? { kind: 'lab_role' as const, role: role.role } : { kind: 'owner' as const }
      const session = activeSession ?? (await ensureSession())
      const transcript = activeTranscript ?? (await ensureTranscript(session))
      try {
        const updated = await updateAgentAuthority.mutateAsync({
          sessionId: session.id,
          agentId: transcript.id,
          authority: nextAuthority,
        })
        showSessionNotice(
          session.id,
          transcript.id,
          nextAuthority.kind === 'owner'
            ? `Agent role reset to Owner (${updated.effective_role_name}).`
            : `Agent role set to ${updated.effective_role_name}.`,
        )
      } catch (error) {
        showSessionNotice(
          session.id,
          transcript.id,
          formatApiErrorMessage(error, 'Could not update agent role.'),
          'error',
        )
      }
    },
    [
      activeSession,
      activeSessionIsLinked,
      activeTranscript,
      ensureSession,
      ensureTranscript,
      showSessionNotice,
      assignableLabRolesQuery.data,
      updateAgentAuthority,
    ],
  )

  const activeMemoryNamespaces = useMemo(() => {
    const transcriptId = activeTranscript?.id
    if (transcriptId && transcriptId in pendingMemoryNamespacesByTranscript) {
      return pendingMemoryNamespacesByTranscript[transcriptId]
    }
    return activeTranscript?.memory_namespaces ?? null
  }, [activeTranscript?.id, activeTranscript?.memory_namespaces, pendingMemoryNamespacesByTranscript])

  const memoryCommandOptions = useMemo(
    () => agentMemoryOptions(labMemoryNamespaces, activeMemoryNamespaces),
    [activeMemoryNamespaces, labMemoryNamespaces],
  )

  const handleToggleMemoryNamespace = useCallback(
    async (option: CommandOption) => {
      if (activeSessionIsLinked) return
      try {
        const session = activeSession ?? (await ensureSession())
        const transcript = activeTranscript ?? (await ensureTranscript(session))
        const id = transcript.id
        const current = id in pendingMemoryNamespacesRef.current
          ? pendingMemoryNamespacesRef.current[id]
          : transcript.memory_namespaces ?? null
        const next = toggleMemoryNamespace(current, option.value)
        pendingMemoryNamespacesRef.current[id] = next
        setPendingMemoryNamespacesByTranscript((prev) => ({ ...prev, [id]: next }))

        const save = async () => {
          await setSessionTranscriptMemoryNamespaces.mutateAsync({
            labId,
            sessionId: session.id,
            transcriptId: id,
            operationId: crypto.randomUUID(),
            memoryNamespaces: next,
          })
        }
        const previous = memoryChangesRef.current.get(id) ?? Promise.resolve()
        const change = previous.then(save, save)
        memoryChangesRef.current.set(id, change)
        try {
          await change
          if (memoryChangesRef.current.get(id) === change) {
            showSessionNotice(
              session.id,
              id,
              next === null
                ? 'Agent memory scope cleared (all lab memory).'
                : next.length === 0
                  ? 'Agent memory disabled.'
                  : `Agent memory scoped to: ${next.join(', ')}.`,
            )
          }
        } finally {
          if (memoryChangesRef.current.get(id) === change) {
            memoryChangesRef.current.delete(id)
            delete pendingMemoryNamespacesRef.current[id]
            setPendingMemoryNamespacesByTranscript((prev) => {
              const updated = { ...prev }
              delete updated[id]
              return updated
            })
          }
        }
      } catch (error) {
        if (activeSessionId) {
          showSessionNotice(
            activeSessionId,
            activeCanonicalTranscriptId,
            formatApiErrorMessage(error, 'Could not update agent memory namespaces.'),
            'error',
          )
        }
      }
    },
    [
      activeCanonicalTranscriptId,
      activeSession,
      activeSessionId,
      activeSessionIsLinked,
      activeTranscript,
      ensureSession,
      ensureTranscript,
      labId,
      setSessionTranscriptMemoryNamespaces,
      showSessionNotice,
    ],
  )

  return {
    approvalModeChangesRef,
    memoryChangesRef,
    handleApprovalModeChange,
    roleCommandOptions,
    handleSelectAgentRole,
    memoryCommandOptions,
    handleToggleMemoryNamespace,
  }
}
