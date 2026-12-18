import PendingAgentRequestControl from '@/components/agent/PendingAgentRequestControl'
import type { SessionTranscriptSummary } from '@/types'
import { projectAgentLabel } from '@/utils/agentLabel'

type Source = NonNullable<SessionTranscriptSummary['delegated_requests']>[number]

interface DelegatedRequestsProps {
  requests?: Source[]
  onApprove: (source: Source) => void
  onReject: (source: Source) => void
  onAnswer: (answers: Record<string, string | string[]>, source: Source) => void
}

export default function DelegatedRequests({ requests, onApprove, onReject, onAnswer }: DelegatedRequestsProps) {
  if (!requests?.length) return null
  return (
    <div className="max-h-[40vh] space-y-2 overflow-y-auto p-2">
      {requests.map((source) => {
        const agentLabel = projectAgentLabel({
          ordinal: source.agentOrdinal,
          display_name: source.agentName,
          starter_preview: source.agentStarterPreview,
        }).label
        return (
        <section key={`${source.agentId}:${source.pending.kind}:${source.pending.request_id}`} className="rounded-md border border-amber-500/40 p-2">
          <header className="mb-2 break-words text-xs font-semibold">
            {agentLabel} · {source.sessionTitle}
            <div className="break-all font-mono text-[11px] font-normal">
              Agent {source.agentId} · Session {source.sessionId}
            </div>
            {source.repo && (
              <div className="mt-1 break-all font-mono">
                {source.repo} · {source.branch} · {source.worktree ?? 'Checkout pending preparation'}
              </div>
            )}
          </header>
          <PendingAgentRequestControl
            autoFocus={false}
            pendingQuestion={source.pending.question ?? undefined}
            pendingRequest={source.pending.permission ?? undefined}
            onPermissionApprove={() => void onApprove(source)}
            onPermissionReject={() => void onReject(source)}
            onQuestionResponse={(answers) => void onAnswer(answers, source)}
          />
        </section>
        )
      })}
    </div>
  )
}
