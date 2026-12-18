import type { KeyboardEvent, MouseEventHandler, ReactNode } from 'react'

import { cn } from '@/utils/cn'

interface PanelDetailRowProps {
  label: ReactNode
  children?: ReactNode
  align?: 'start' | 'center'
  labelIndent?: number
  className?: string
  onClick?: MouseEventHandler<HTMLDivElement>
}

/** Shared label/value row used by node-detail tabs. */
export default function PanelDetailRow({
  label,
  children,
  align = 'start',
  labelIndent = 0,
  className,
  onClick,
}: PanelDetailRowProps) {
  const handleKeyDown = (event: KeyboardEvent<HTMLDivElement>) => {
    if (!onClick || (event.key !== 'Enter' && event.key !== ' ')) return
    event.preventDefault()
    event.currentTarget.click()
  }

  return (
    <div
      className={cn(
        'grid grid-cols-[7rem_minmax(0,1fr)] gap-3 py-1.5 text-sm',
        align === 'center' ? 'items-center' : 'items-start',
        onClick && 'group cursor-pointer rounded-lg hover:bg-white/[0.02]',
        className,
      )}
      onClick={onClick}
      onKeyDown={handleKeyDown}
      role={onClick ? 'button' : undefined}
      tabIndex={onClick ? 0 : undefined}
    >
      <dt
        className="min-w-0 overflow-hidden text-xs text-fg-muted"
        style={labelIndent > 0 ? { paddingLeft: `${labelIndent * 0.75}rem` } : undefined}
      >
        {label}
      </dt>
      <dd className="min-w-0 text-fg">{children}</dd>
    </div>
  )
}
