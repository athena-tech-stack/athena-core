import type { ReactNode } from 'react'

interface PanelSectionProps {
  children: ReactNode
  'aria-label'?: string
  'aria-labelledby'?: string
  /** Render the full-width bottom divider separating stacked lab tab bands. */
  bordered?: boolean
  className?: string
  innerClassName?: string
}

/**
 * Full-width lab-tab band with canonical horizontal width (`max-w-5xl`) and
 * padding (`px-5 py-5`), keeping Compute, Credentials, and Settings aligned.
 */
export function PanelSection({
  children,
  'aria-label': ariaLabel,
  'aria-labelledby': ariaLabelledBy,
  bordered = true,
  className = '',
  innerClassName = '',
}: PanelSectionProps) {
  const sectionClass = [bordered ? 'border-b border-line' : '', className]
    .filter(Boolean)
    .join(' ')

  return (
    <section
      aria-label={ariaLabel}
      aria-labelledby={ariaLabelledBy}
      className={sectionClass || undefined}
    >
      <div className={`mx-auto max-w-5xl px-5 py-5 ${innerClassName}`.trim()}>
        {children}
      </div>
    </section>
  )
}

interface PanelSectionHeaderProps {
  title: ReactNode
  description: ReactNode
  icon: ReactNode
  action?: ReactNode
  titleId?: string
}

/** Canonical icon + title + description + action header for lab tab sections. */
export function PanelSectionHeader({
  title,
  description,
  icon,
  action,
  titleId,
}: PanelSectionHeaderProps) {
  return (
    <div className="flex items-start justify-between gap-4">
      <div className="min-w-0">
        <div className="flex items-center gap-2">
          <span className="text-athena-500">{icon}</span>
          <h3 id={titleId} className="font-semibold text-fg text-lg">
            {title}
          </h3>
        </div>
        <p className="mt-1 text-sm text-fg-muted">{description}</p>
      </div>
      {action ? <div className="shrink-0">{action}</div> : null}
    </div>
  )
}
