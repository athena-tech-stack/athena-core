import { createElement } from 'react'

interface LoadingSpinnerProps {
  label?: string
  size?: 'xs' | 'sm' | 'md'
  className?: string
  tone?: 'accent' | 'current'
  /** A labeled, busy action already announces its progress. */
  decorative?: boolean
}

/** Shared, spinner-only progress with an accessible name. */
export default function LoadingSpinner({ label = 'Loading', size = 'sm', className = '', tone = 'accent', decorative = false }: LoadingSpinnerProps) {
  return createElement('span', {
    role: decorative ? undefined : 'status',
    'aria-label': decorative ? undefined : label,
    'aria-hidden': decorative || undefined,
    className: `inline-flex shrink-0 items-center justify-center ${className}`,
  }, createElement('span', {
    'aria-hidden': true,
    className: `block shrink-0 rounded-full border-2 animate-spin motion-reduce:animate-none ${tone === 'current' ? 'border-current border-r-transparent' : 'border-line border-t-athena-500'} ${size === 'xs' ? 'h-3 w-3' : size === 'sm' ? 'h-4 w-4' : 'h-8 w-8'}`,
  }))
}

/** The same indicator centered in an initial page, pane, or section read. */
export function CenteredLoader({ label = 'Loading', size = 'md', className = '' }: LoadingSpinnerProps) {
  return createElement('div', {
    className: `flex items-center justify-center ${className}`,
  }, createElement(LoadingSpinner, { label, size }))
}
