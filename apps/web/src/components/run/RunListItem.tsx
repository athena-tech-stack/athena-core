import type { ReactNode } from 'react'
import { Link } from 'react-router-dom'
import { ArrowRight } from 'lucide-react'
import { formatRunTitle } from '@/utils/runTitle'

interface RunListItemProps {
  /** Run-view link target, e.g. `/app/labs/{labId}?tab=runsView&runId={runId}`. */
  to: string
  runNumber: number
  runName?: string | null
  /** Status dot class (see `@/constants/runStatus`). */
  dotClass: string
  statusLabel: string
  /** Icon meta row rendered under the title (node count, repo summary, …). */
  meta?: ReactNode
  /** ISO timestamp rendered inline at the end of the meta row. */
  timestamp?: string | null
  /** Trailing full-width content (e.g. a waiting-for-compute notice). */
  children?: ReactNode
}

/**
 * Shared run row used by lab-wide and runner-scoped Recent Runs lists. Mirrors
 * the runs-view sidebar card: title on the first line, metadata and timestamp on
 * an indented second line. Links into the run view.
 */
export function RunListItem({
  to,
  runNumber,
  runName,
  dotClass,
  statusLabel,
  meta,
  timestamp,
  children,
}: RunListItemProps) {
  const runTitle = formatRunTitle(runNumber, runName)
  const runNumberPrefix = `#${runNumber} · `
  return (
    <Link
      to={to}
      className="block border border-line rounded-lg px-3 py-2.5 hover:border-line-hover hover:bg-bg-secondary/50 transition-colors group"
    >
      {/* Row 1: status dot + title (mirrors the runsView sidebar card — the dot
          is centered against the title line, the row height comes from min-h-7,
          and the hover arrow trails on the far right). The dot color carries the
          status; its tooltip names it. */}
      <div className="flex min-h-7 items-center justify-between gap-2">
        <div className="flex min-w-0 flex-1 items-center gap-3">
          <div
            className={`w-2 h-2 rounded-full flex-shrink-0 ${dotClass}`}
            title={statusLabel}
            aria-label={statusLabel}
            role="img"
          />
          <div className="min-w-0 flex-1">
            <span
              className="block truncate text-sm font-medium text-fg group-hover:text-athena-400 transition-colors"
              title={runTitle}
            >
              <span className="text-fg-muted font-normal">{runNumberPrefix}</span>
              {runTitle.slice(runNumberPrefix.length)}
            </span>
          </div>
        </div>
        <ArrowRight className="w-4 h-4 flex-shrink-0 text-fg-subtle opacity-0 group-hover:opacity-100 transition-opacity" />
      </div>

      {/* Row 2: metadata + timestamp, indented to align under the title */}
      {(meta != null || timestamp) && (
        <div className="mt-1 flex items-center gap-3 pl-5 text-[11px] text-fg-muted">
          {meta}
          {timestamp && (
            <span className="ml-auto flex-shrink-0 whitespace-nowrap text-fg-subtle font-mono">
              {new Date(timestamp).toLocaleDateString('en-US', {
                month: 'short',
                day: 'numeric',
                hour: '2-digit',
                minute: '2-digit',
              })}
            </span>
          )}
        </div>
      )}
      {children}
    </Link>
  )
}
