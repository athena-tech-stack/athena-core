import type { ReactNode } from 'react'
import { type LucideIcon, ChevronRight, CircleStop, KeyRound, MessageCircleQuestion, Terminal } from 'lucide-react'

import type { SessionAgentInteraction } from '@/types'
import ToolCallCardView from './ToolCallCardView'
import { formatToolName } from './formatToolName'
import PendingAgentRequestControl from './PendingAgentRequestControl'
import type { AgentOutput, AgentQuestion } from './types'

type AgentInteractionOutput = Extract<AgentOutput, { type: 'agent_interaction' }>

interface AgentInteractionHistoryCardProps {
  output: AgentInteractionOutput
  pendingQuestion?: AgentQuestion
  onQuestionResponse?: (answers: Record<string, string | string[]>) => void
}

function durableQuestion(
  interaction: Extract<SessionAgentInteraction, { kind: 'question_request' }>,
): AgentQuestion {
  return {
    request_id: interaction.request_id,
    questions: interaction.questions.map((question) => ({
      id: question.question_id,
      question: question.question,
      header: question.header,
      options: question.options,
      multi_select: question.multi_select,
      allow_other: question.allow_other,
      secret: question.secret,
    })),
  }
}

function readableParameters(value: unknown): string {
  try {
    return JSON.stringify(value, (_, item: unknown) => (
      typeof item === 'bigint' ? item.toString() : item
    ), 2)
  } catch {
    return String(value)
  }
}

function RequestHistoryCard({
  request, icon: Icon, title, status, children,
}: {
  request: Extract<SessionAgentInteraction, { kind: 'approval_request' | 'question_request' }>
  icon: LucideIcon
  title: string
  status?: 'Pending' | 'Approved' | 'Rejected' | 'Stopped' | 'Answered' | 'Cancelled'
  children: ReactNode
}) {
  const statusClass = status === 'Approved'
    ? 'text-success'
    : status === 'Rejected' ? 'text-error' : 'text-fg-subtle'

  return (
    <details
      data-request-id={request.request_id}
      className="group ml-6 overflow-hidden rounded-lg border border-line bg-bg-secondary"
    >
      <summary className="flex w-full cursor-pointer list-none items-center gap-2 px-3 py-2 text-xs text-fg-muted transition-colors hover:bg-bg-tertiary/50 [&::-webkit-details-marker]:hidden">
        <Icon aria-hidden="true" className="h-3.5 w-3.5 shrink-0" />
        <span className="min-w-0 truncate font-medium">{title}</span>
        {request.total > 1 ? (
          <span className="shrink-0 text-[10px] text-fg-subtle">
            {request.ordinal} of {request.total}
          </span>
        ) : null}
        {status ? (
          <span className={`ml-auto shrink-0 text-[10px] ${statusClass}`}>{status}</span>
        ) : null}
        <ChevronRight aria-hidden="true" className={`${status ? '' : 'ml-auto '}h-3.5 w-3.5 shrink-0 transition-transform group-open:rotate-90`} />
      </summary>
      <div className="max-h-64 space-y-2 overflow-y-auto border-t border-line bg-bg px-3 py-2 text-xs text-fg-muted">
        {children}
      </div>
    </details>
  )
}

const APPROVAL_KIND_LABELS: Record<
  Extract<SessionAgentInteraction, { kind: 'approval_request' }>['approval_kind'],
  string
> = {
  tool: 'Tool',
  command: 'Command',
  file_change: 'File change',
}

function formatApprovalKind(
  kind: Extract<SessionAgentInteraction, { kind: 'approval_request' }>['approval_kind'],
): string {
  return APPROVAL_KIND_LABELS[kind] ?? kind
}

function ApprovalRequestCard({
  interaction,
  resolution,
}: {
  interaction: Extract<SessionAgentInteraction, { kind: 'approval_request' }>
  resolution?: 'Approved' | 'Rejected' | 'Stopped'
}) {
  if (interaction.approval_kind === 'tool' && interaction.tool_name) {
    return (
      <ToolCallCardView
        requestId={interaction.request_id}
        rawName={interaction.tool_name}
        displayName={formatToolName(interaction.tool_name)}
        input={interaction.parameters}
        pendingStatus={{
          label: resolution ?? 'Awaiting approval',
          spinner: false,
        }}
      />
    )
  }

  return (
    <RequestHistoryCard
      request={interaction}
      icon={Terminal}
      title={interaction.tool_name ? formatToolName(interaction.tool_name) : interaction.summary}
      status={resolution ?? 'Pending'}
    >
      {interaction.tool_name ? <p>{interaction.summary}</p> : null}
      <div>
        Type: <span className="font-mono text-athena-400">{formatApprovalKind(interaction.approval_kind)}</span>
        {interaction.tool_name ? (
          <> · Tool: <span className="font-mono text-athena-400">{interaction.tool_name}</span></>
        ) : null}
      </div>
      {interaction.reason ? <p>{interaction.reason}</p> : null}
      {interaction.command.length > 0 ? (
        <div className="rounded border border-line/60 bg-bg px-2.5 py-2">
          <code className="block break-all text-xs text-fg">
            {interaction.command.join(' ')}
          </code>
          {interaction.cwd ? (
            <div className="mt-1 text-[11px] text-fg-muted">cwd: {interaction.cwd}</div>
          ) : null}
        </div>
      ) : null}
      {interaction.file_changes.length > 0 ? (
        <div className="rounded border border-line/60 bg-bg px-2.5 py-2 text-xs">
          {interaction.file_changes.map((change) => (
            <div key={`${change.kind}:${change.path}`}>
              <span className="text-fg-muted">{change.kind}</span> {change.path}
            </div>
          ))}
        </div>
      ) : null}
      {interaction.parameters !== undefined ? (
        <pre className="max-h-48 overflow-auto rounded border border-line/60 bg-bg px-2.5 py-2 text-xs text-fg-muted">
          {readableParameters(interaction.parameters)}
        </pre>
      ) : null}
    </RequestHistoryCard>
  )
}

function QuestionRequestCard({
  interaction,
  resolution,
}: {
  interaction: Extract<SessionAgentInteraction, { kind: 'question_request' }>
  resolution?: 'Answered' | 'Cancelled'
}) {
  return (
    <RequestHistoryCard
      request={interaction}
      icon={MessageCircleQuestion}
      title="Input requested"
      status={resolution}
    >
      {interaction.questions.map((question) => (
        <div key={question.question_id} className="space-y-1 break-words">
          <p className="font-medium text-fg">{question.question}</p>
          {question.secret && (
            <span className="inline-flex items-center gap-1 text-[10px] text-fg-muted">
              <KeyRound className="h-3 w-3" /> Secret response
            </span>
          )}
          {question.options.length > 0 && (
            <ul className="space-y-1">
              {question.options.map((option) => (
                <li key={option.label}>
                  <span className="text-fg">{option.label}</span>
                  {option.description ? ` — ${option.description}` : ''}
                </li>
              ))}
            </ul>
          )}
        </div>
      ))}
    </RequestHistoryCard>
  )
}

export default function AgentInteractionHistoryCard({
  output,
  pendingQuestion,
  onQuestionResponse,
}: AgentInteractionHistoryCardProps) {
  const { interaction } = output

  if (
    interaction.kind === 'question_request'
    && !output.metadata?.questionResolution
    && pendingQuestion?.request_id === interaction.request_id
  ) {
    return (
      <div data-request-id={interaction.request_id} className="ml-3">
        <PendingAgentRequestControl
          pendingQuestion={durableQuestion(interaction)}
          pendingContext={interaction.total > 1 ? {
            eyebrow: 'Input phase',
            title: interaction.questions[0]?.question ?? 'Input requested',
            currentIndex: Math.max(0, interaction.ordinal - 1),
            totalCount: interaction.total,
          } : undefined}
          onQuestionResponse={onQuestionResponse}
        />
      </div>
    )
  }

  switch (interaction.kind) {
    case 'approval_request':
      return <ApprovalRequestCard interaction={interaction} resolution={output.metadata?.approval?.decision} />
    case 'question_request':
      return <QuestionRequestCard interaction={interaction} resolution={output.metadata?.questionResolution} />
    case 'approval_response':
      return (
        <div className="flex justify-end" data-request-id={interaction.request_id}>
          <div className="rounded-lg border border-line bg-fg/[0.06] px-3 py-2 text-sm text-fg">
            {interaction.approved ? 'Approved request.' : 'Rejected request.'}
          </div>
        </div>
      )
    case 'question_response':
      return (
        <div className="flex justify-end" data-request-id={interaction.request_id}>
          <div className="max-w-[80%] whitespace-pre-wrap rounded-lg border border-line bg-fg/[0.06] px-3 py-2 text-sm text-fg">
            {interaction.public_text || 'Response submitted.'}
          </div>
        </div>
      )
    case 'interrupt':
      return (
        <div className="flex items-center justify-center gap-2 py-1 text-xs text-fg-muted">
          <CircleStop className="h-3.5 w-3.5" />
          <span>{interaction.reason ? `Agent stopped: ${interaction.reason}` : 'Agent stopped.'}</span>
        </div>
      )
  }
}
