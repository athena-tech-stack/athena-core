import type { ReactNode } from 'react'

interface EmptyRunsStateProps {
  title: string
  description: ReactNode
  /** Optional CTA (e.g. a "Build a workflow" button). */
  action?: ReactNode
}

/** Shared full-bodied empty state for run list sections. */
export function EmptyRunsState({ title, description, action }: EmptyRunsStateProps) {
  return (
    <div className="border border-line rounded-xl p-8 text-center">
      <h3 className="font-semibold text-fg mb-2 text-lg">{title}</h3>
      <p className="text-fg-muted text-sm mb-4">{description}</p>
      {action}
    </div>
  )
}
