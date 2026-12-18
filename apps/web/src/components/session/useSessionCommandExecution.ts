import { useCallback } from 'react'

import { useUpdateAgentAuthority } from '@/api/hooks/rbac'
import { api, formatApiErrorMessage } from '@/api/client'
import type { Command } from '@/components/agent/commands'
import { matchingModelRoutes } from '@/components/agent/BuildInputBarModel'
import type {
  AgentAuthority,
  AssignableLabRolesResponse,
  SessionSummary,
  SessionTranscriptSummary,
} from '@/types'
import { useSessionPanelNotice } from './useSessionPanelNotice'
import { useSessionPanelResources } from './useSessionPanelResources'

type SessionResources = ReturnType<typeof useSessionPanelResources>

interface SessionCommandExecutionOptions {
  activeSession: SessionSummary | null
  activeSessionIsLinked: boolean
  activeTranscript: SessionTranscriptSummary | null
  activeCanonicalTranscriptId: string | null
  applyTranscriptModelChange: (
    modelRouteId: string | null,
    targetTranscript?: SessionTranscriptSummary | null,
  ) => Promise<void>
  ensureSession: () => Promise<SessionSummary>
  ensureTranscript: (session: SessionSummary) => Promise<SessionTranscriptSummary>
  handleClearActiveTranscript: (session: SessionSummary) => Promise<void>
  handleCreateAgent: () => Promise<unknown>
  labId: string
  renameSessionTranscript: SessionResources['renameSessionTranscript']
  sessionModelRoutes: SessionResources['sessionModelRoutes']
  showSessionNotice: ReturnType<typeof useSessionPanelNotice>['showSessionNotice']
}

export function useSessionCommandExecution({
  activeSession,
  activeSessionIsLinked,
  activeTranscript,
  activeCanonicalTranscriptId,
  applyTranscriptModelChange,
  ensureSession,
  ensureTranscript,
  handleClearActiveTranscript,
  handleCreateAgent,
  labId,
  renameSessionTranscript,
  sessionModelRoutes,
  showSessionNotice,
}: SessionCommandExecutionOptions) {
  const { mutateAsync: updateAgentAuthority } = useUpdateAgentAuthority(labId)
  return useCallback(
    async (cmd: Command, args?: string) => {
      if (activeSessionIsLinked) return
      const trimmedArgs = args?.trim() ?? ''

      if (cmd.name === 'new') {
        await handleCreateAgent()
        return
      }

      const session = activeSession ?? (await ensureSession())

      switch (cmd.name) {
        case 'clear':
          await handleClearActiveTranscript(session)
          return
        case 'rename': {
          const transcript = activeTranscript ?? (await ensureTranscript(session))
          const normalized = trimmedArgs.replace(/\s+/g, ' ').trim()
          if (!normalized) {
            showSessionNotice(
              session.id,
              transcript.id,
              'Enter a name to rename this agent. Usage: /rename <name> (or /rename reset)',
            )
            return
          }
          const isReset = normalized.toLowerCase() === 'reset'
          if (!isReset && normalized.length > 120) {
            showSessionNotice(
              session.id,
              transcript.id,
              'Agent title must be at most 120 characters.',
              'error',
            )
            return
          }
          try {
            await renameSessionTranscript.mutateAsync({
              labId,
              sessionId: session.id,
              transcriptId: transcript.id,
              title: isReset ? null : normalized,
            })
            showSessionNotice(
              session.id,
              transcript.id,
              isReset ? 'Agent name reset.' : `Agent renamed to "${normalized}".`,
            )
          } catch (error) {
            showSessionNotice(
              session.id,
              transcript.id,
              formatApiErrorMessage(error, 'Could not rename agent.'),
              'error',
            )
          }
          return
        }
        case 'resume': {
          const transcriptId = activeCanonicalTranscriptId ?? session.open_transcript_id
          if (!transcriptId) return
          showSessionNotice(session.id, transcriptId, 'No other agents to resume.')
          return
        }
        case 'role': {
          const transcript = activeTranscript ?? (await ensureTranscript(session))
          try {
            const assignable = await api.get<AssignableLabRolesResponse>(
              `/labs/${labId}/roles/assignable`,
            )
            if (!trimmedArgs) {
              const options = [
                `owner (${assignable.caller_role_name})`,
                ...assignable.roles
                  .filter((r) => r.assignable)
                  .map((r) => r.name),
              ]
              showSessionNotice(
                session.id,
                transcript.id,
                `Assignable roles: ${options.join(', ')}. Usage: /role <name>`,
              )
              return
            }
            const query = trimmedArgs.toLowerCase()
            let authority: AgentAuthority
            if (query === 'owner' || query === 'mine' || query === 'default') {
              authority = { kind: 'owner' }
            } else {
              const matched = assignable.roles.find(
                (r) => r.name.toLowerCase() === query,
              )
              if (!matched) {
                showSessionNotice(
                  session.id,
                  transcript.id,
                  `Unknown role "${trimmedArgs}". Run /role to see assignable roles.`,
                  'error',
                )
                return
              }
              if (!matched.assignable) {
                showSessionNotice(
                  session.id,
                  transcript.id,
                  `Role "${matched.name}" exceeds your Lab Role permissions.`,
                  'error',
                )
                return
              }
              authority = { kind: 'lab_role', role: matched.role }
            }
            const updated = await updateAgentAuthority({ sessionId: session.id, agentId: transcript.id, authority })
            showSessionNotice(
              session.id,
              transcript.id,
              authority.kind === 'owner'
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
          return
        }
        case 'model': {
          if (!trimmedArgs) return
          const matchingRoutes = matchingModelRoutes(sessionModelRoutes, trimmedArgs)
          if (matchingRoutes.length !== 1) {
            const transcript = await ensureTranscript(session)
            const message =
              matchingRoutes.length > 1
              ? `Multiple model routes match "${trimmedArgs}". Use \`/model\` to choose a route.`
              : `Unknown agent model "${trimmedArgs}". Use \`/model\` to browse available models.`
            showSessionNotice(session.id, transcript.id, message, 'error')
            return
          }
          const [matchingRoute] = matchingRoutes
          if (!matchingRoute.selectable) {
            const transcript = activeTranscript ?? (await ensureTranscript(session))
            showSessionNotice(
              session.id,
              transcript.id,
              matchingRoute.unavailable_reason?.detail ||
                matchingRoute.unavailable_reason?.short_label ||
                'This agent model is unavailable.',
              'error',
            )
            return
          }
          await applyTranscriptModelChange(matchingRoute.id, activeTranscript)
          return
        }
        default:
          return
      }
    },
    [
      activeSession,
      activeSessionIsLinked,
      activeTranscript,
      activeCanonicalTranscriptId,
      applyTranscriptModelChange,
      ensureSession,
      ensureTranscript,
      handleClearActiveTranscript,
      handleCreateAgent,
      labId,
      renameSessionTranscript,
      sessionModelRoutes,
      showSessionNotice,
      updateAgentAuthority,
    ],
  )

}
