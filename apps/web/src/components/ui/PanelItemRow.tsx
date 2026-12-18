import type { ReactNode } from 'react'

interface PanelItemRowProps {
  icon: ReactNode
  title: ReactNode
  chips?: ReactNode
  metadata?: ReactNode
  actions?: ReactNode
  children?: ReactNode
  selected?: boolean
  onSelect?: () => void
  selectAriaLabel?: string
  ariaPressed?: boolean
  className?: string
}

interface PanelItemChipProps {
  children: ReactNode
  tone?: 'default' | 'danger'
  title?: string
}

export function PanelItemChip({ children, tone = 'default', title }: PanelItemChipProps) {
  const toneClass = tone === 'danger'
    ? 'border-error/30 bg-error/10 text-error'
    : 'border-line bg-bg text-fg-muted'

  return (
    <span
      title={title}
      className={`inline-flex shrink-0 items-center rounded-full border px-2 py-0.5 font-mono text-[10px] font-medium leading-none ${toneClass}`}
    >
      {children}
    </span>
  )
}

export function PanelItemRow({
  icon,
  title,
  chips,
  metadata,
  actions,
  children,
  selected = false,
  onSelect,
  selectAriaLabel,
  ariaPressed,
  className,
}: PanelItemRowProps) {
  const rowTone = selected
    ? 'border-athena-500/20 bg-athena-500/[0.025]'
    : 'border-line'

  const content = (
    <>
      <div className="mt-0.5 flex h-9 w-9 shrink-0 items-center justify-center rounded-lg bg-bg-secondary">
        {icon}
      </div>
      <div className="min-w-0 flex-1">
        <div className="flex min-w-0 items-center gap-2">
          <span className="min-w-0 truncate font-mono text-sm font-medium text-fg">{title}</span>
          {chips}
        </div>
        {metadata ? (
          <p className="mt-0.5 truncate whitespace-nowrap text-xs text-fg-muted">{metadata}</p>
        ) : null}
      </div>
    </>
  )

  return (
    <div className={`flex items-center justify-between rounded-lg border px-4 py-3 transition-colors ${rowTone} ${className ?? ''}`}>
      {onSelect ? (
        <button
          type="button"
          onClick={onSelect}
          aria-pressed={ariaPressed}
          aria-label={selectAriaLabel}
          className="min-w-0 flex flex-1 items-start gap-3 rounded text-left outline-none focus-visible:ring-2 focus-visible:ring-athena-500/40"
        >
          {content}
        </button>
      ) : (
        <div className="min-w-0 flex flex-1 items-start gap-3">
          {content}
        </div>
      )}
      {actions ? (
        <div className="flex shrink-0 items-center gap-1">{actions}</div>
      ) : null}
      {children}
    </div>
  )
}
