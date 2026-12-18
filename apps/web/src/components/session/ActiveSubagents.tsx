import { Bot } from 'lucide-react'

import type { SessionTranscriptSummary } from '@/types'
import { projectAgentLabel } from '@/utils/agentLabel'
import { formatAgentActivity } from './sessionPanelProjections'

type Subagent = NonNullable<SessionTranscriptSummary['children']>[number]

interface ActiveSubagentsProps {
  subagents?: Subagent[]
  onOpenSubagent: (subagent: Subagent) => void
}

function subagentStatusTone(subagent: Subagent): string {
  const status = subagent.status.toLowerCase()
  if (status === 'waiting' || status === 'waiting_for_approval' || status === 'waiting_for_input') {
    return 'bg-amber-400'
  }
  if (status === 'running' || subagent.pendingCount > 0 || Boolean(subagent.activity)) {
    return 'bg-athena-500 animate-pulse'
  }
  return 'bg-fg-subtle/60'
}

export default function ActiveSubagents({ subagents, onOpenSubagent }: ActiveSubagentsProps) {
  if (!subagents?.length) return null

  return (
    <section
      aria-label="Active subagents"
      data-testid="active-subagents"
      className="border-t border-line/70 px-4 py-2 text-xs"
    >
      <div className="flex max-h-36 flex-col gap-1 overflow-y-auto">
        {subagents.map((subagent) => {
          const projected = projectAgentLabel({
            ordinal: subagent.ordinal,
            display_name: subagent.displayName,
            starter_preview: subagent.starterPreview,
          })
          const status = subagent.status.toLowerCase()
          const isWaiting =
            status === 'waiting' || status === 'waiting_for_approval' || status === 'waiting_for_input'
          const activityLabel = isWaiting
            ? 'Waiting'
            : formatAgentActivity(subagent.activity, subagent.activeTools)

          return (
            <button
              key={subagent.id}
              type="button"
              title={activityLabel ? `${projected.label} · ${activityLabel}` : projected.label}
              onClick={() => onOpenSubagent(subagent)}
              className="group flex w-fit max-w-full items-center gap-1.5 text-left text-xs transition"
            >
              <Bot aria-hidden="true" className="h-3.5 w-3.5 shrink-0 text-athena-400" />
              <span className="min-w-0 truncate text-athena-400 group-hover:text-athena-300 group-hover:underline">
                {projected.label}
              </span>
              {activityLabel ? (
                <span className="shrink-0 text-[10px] text-fg-subtle">
                  {activityLabel}
                </span>
              ) : null}
              <span
                aria-hidden="true"
                className={`h-1.5 w-1.5 shrink-0 rounded-full ${subagentStatusTone(subagent)}`}
              />
            </button>
          )
        })}
      </div>
    </section>
  )
}
