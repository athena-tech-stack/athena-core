import type { ReactNode } from 'react'
import type { LucideIcon } from 'lucide-react'
import RetryButton from '@athena/frontend/RetryButton'
import { cn } from '@/utils/cn'

export type StateTone = 'neutral' | 'error' | 'warning' | 'success'
type StateScope = 'viewport' | 'page' | 'canvas' | 'pane' | 'section' | 'message' | 'inline'

interface StateViewProps {
  scope?: StateScope
  kind?: 'status' | 'empty'
  icon?: LucideIcon
  tone?: StateTone
  title: ReactNode
  description?: ReactNode
  action?: ReactNode
  onRetry?: () => void | Promise<unknown>
  role?: 'alert' | 'status'
  titleLevel?: 1 | 2 | 3
  className?: string
}

const iconTones: Record<StateTone, string> = {
  neutral: 'text-fg-subtle',
  error: 'text-error',
  warning: 'text-athena-400',
  success: 'text-success',
}

const layouts: Record<StateScope, string> = {
  viewport: 'grid min-h-screen place-items-center px-6 py-10 text-center',
  page: 'grid h-full place-items-center px-6 py-10 text-center',
  canvas: 'absolute inset-x-0 top-1/2 -translate-y-16 px-6 text-center',
  pane: 'flex h-full flex-col items-center justify-center px-4 py-8 text-center',
  section: 'text-center',
  message: 'flex h-full w-full flex-col items-center justify-center gap-3 p-6 text-center text-sm',
  inline: 'flex items-center gap-2 text-xs',
}

/** Scope owns geometry; callers supply the subject, outcome, and recovery. */
export default function StateView({
  scope = 'page',
  kind = 'status',
  icon: Icon,
  tone = 'neutral',
  title,
  description,
  action,
  onRetry,
  role,
  titleLevel = scope === 'pane' ? 3 : 2,
  className,
}: StateViewProps) {
  const pageLayout = scope === 'viewport' || scope === 'page' || scope === 'canvas'
  const compact = scope === 'message' || scope === 'inline' || scope === 'section'
  const Title = compact ? 'p' : `h${titleLevel}` as 'h1' | 'h2' | 'h3'
  const recovery = onRetry
    ? <RetryButton className={compact ? 'text-xs' : 'text-sm'} onClick={onRetry} />
    : action

  return (
    <div role={role ?? (onRetry ? 'alert' : undefined)} className={cn(layouts[scope], 'text-fg-muted', className)}>
      <div className={cn(
        'w-full',
        scope === 'inline' ? 'flex items-center gap-2' : 'mx-auto',
        pageLayout && 'max-w-md',
      )}>
        {Icon ? (
          <div className={cn(
            iconTones[tone],
            scope === 'pane' ? 'mx-auto mb-3 flex h-10 w-10 items-center justify-center rounded-xl bg-fg-subtle/10' : scope === 'inline' ? 'shrink-0' : 'mx-auto mb-4 w-fit',
          )}>
            <Icon aria-hidden="true" className={scope === 'pane' ? 'h-5 w-5' : scope === 'inline' ? 'h-4 w-4' : scope === 'section' ? 'h-8 w-8' : 'h-9 w-9'} />
          </div>
        ) : null}
        <div className={scope === 'inline' ? 'min-w-0 flex-1' : undefined}>
          <Title
            title={scope === 'message' && typeof title === 'string' ? title : undefined}
            className={cn(
              compact ? scope === 'inline' ? 'text-xs' : 'text-sm' : titleLevel === 1 ? 'text-2xl' : 'text-lg',
              compact ? 'font-normal' : kind === 'empty' ? scope === 'pane' ? 'font-normal' : 'font-semibold text-fg' : 'font-medium',
              scope === 'message' ? 'max-w-full truncate' : undefined,
            )}
          >
            {title}
          </Title>
          {description ? (
            <p className={cn(
              'mx-auto mt-1 text-pretty',
              pageLayout ? 'max-w-sm text-sm leading-6' : 'text-xs text-fg-subtle',
            )}>
              {description}
            </p>
          ) : null}
        </div>
        {recovery ? <div className={scope === 'inline' ? 'shrink-0' : scope === 'message' || scope === 'section' ? 'mt-3' : 'mt-4'}>{recovery}</div> : null}
      </div>
    </div>
  )
}
