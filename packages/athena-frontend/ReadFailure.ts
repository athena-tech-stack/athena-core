import { createElement, type ReactNode } from 'react'
import RetryButton from './RetryButton'

interface ReadFailureProps {
  message: ReactNode
  onRetry?: () => void | Promise<unknown>
  icon?: ReactNode
  layout?: 'inline' | 'stacked'
  align?: 'start' | 'center'
  size?: 'xs' | 'sm'
  gap?: 1 | 2 | 3 | 4
  className?: string
}

const gaps = { 1: 'gap-1', 2: 'gap-2', 3: 'gap-3', 4: 'gap-4' }

/** A concise failed read inside an existing section, field, or panel. */
export default function ReadFailure({
  message,
  onRetry,
  icon,
  layout = 'stacked',
  align = 'start',
  size = 'sm',
  gap = layout === 'inline' ? 2 : 3,
  className = '',
}: ReadFailureProps) {
  return createElement('div', {
    role: 'alert',
    className: [
      'flex text-fg-muted',
      layout === 'inline' ? 'items-center' : 'flex-col',
      layout === 'stacked' && (align === 'center' ? 'items-center text-center' : 'items-start'),
      size === 'xs' ? 'text-xs' : 'text-sm',
      gaps[gap],
      className,
    ].filter(Boolean).join(' '),
  },
  createElement('div', { className: icon ? 'flex items-center gap-2' : undefined },
    icon,
    createElement('span', null, message),
  ),
  onRetry ? createElement(RetryButton, {
    className: 'shrink-0 text-xs',
    onClick: onRetry,
  }) : null)
}
