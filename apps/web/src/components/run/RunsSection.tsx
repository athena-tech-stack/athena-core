import type { ReactNode } from 'react'
import { History } from 'lucide-react'

interface RunsSectionProps {
  /** Heading content (Recent Runs passes JSX for the session-scoped title). */
  title: ReactNode
  /** Optional accessible override when the title is composite JSX. */
  titleAriaLabel?: string | undefined
  /** Muted description rendered under the section heading. */
  description?: ReactNode
  /** Right-aligned header action (e.g. the "All runs" link). */
  headerAction?: ReactNode
  /** Section body: loading skeleton, EmptyRunsState, or RunListItem rows. */
  children: ReactNode
}

/**
 * Shared chrome for run list sections: matches Home section headers with an
 * icon, sans heading, muted description, and optional right-aligned action.
 */
export function RunsSection({
  title,
  titleAriaLabel,
  description,
  headerAction,
  children,
}: RunsSectionProps) {
  return (
    <div className="space-y-4">
      <div className="flex items-center justify-between gap-4">
        <div className="min-w-0">
          <div className="flex items-center gap-2">
            <History className="w-4 h-4 text-athena-500" />
            <h3
              className="min-w-0 whitespace-nowrap font-semibold text-fg text-lg"
              aria-label={titleAriaLabel}
            >
              {title}
            </h3>
          </div>
          {description != null && (
            <p className="mt-1 text-[13px] text-fg-muted">{description}</p>
          )}
        </div>
        {headerAction}
      </div>
      {children}
    </div>
  )
}
