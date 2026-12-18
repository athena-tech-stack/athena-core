import type { ReactNode } from 'react'
import type { LucideIcon } from 'lucide-react'

interface HomePanelShellProps {
  title: string
  icon: LucideIcon
  titleEnd?: ReactNode
  headerEnd?: ReactNode
  children: ReactNode
  footer?: ReactNode
  bodyClassName?: string
  className?: string
}

export function HomePanelSkeleton() {
  return (
    <div className="animate-pulse overflow-hidden rounded-xl border border-line p-3">
      <div className="mb-3 h-4 w-32 rounded bg-bg-tertiary" />
      <div className="h-16 rounded bg-bg-tertiary" />
    </div>
  )
}

export function HomePanelShell({
  title,
  icon: Icon,
  titleEnd,
  headerEnd,
  children,
  footer,
  bodyClassName = 'p-3',
  className = '',
}: HomePanelShellProps) {
  return (
    <div className={`overflow-hidden rounded-xl border border-line ${className}`}>
      <div className="border-b border-line bg-bg-secondary px-3 py-2">
        <div className="flex items-center gap-2">
          <Icon className="h-4 w-4 text-fg-muted" />
          <span className="text-[13px] font-medium text-fg">{title}</span>
          {titleEnd}
          {headerEnd && (
            <div className="ml-auto shrink-0">
              {headerEnd}
            </div>
          )}
        </div>
      </div>

      <div className={bodyClassName}>
        {children}
      </div>

      {footer && (
        <div className="border-t border-line px-3 py-2">
          {footer}
        </div>
      )}
    </div>
  )
}
