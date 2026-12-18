import { createElement, useState, type ButtonHTMLAttributes, type MouseEvent } from 'react'

/** Recovery actions have one appearance across core, hosted, and admin. */
export const recoveryActionClassName = 'inline-flex items-center justify-center gap-1.5 font-medium text-athena-400 transition-colors hover:text-athena-300 focus-visible:outline focus-visible:outline-2 focus-visible:outline-offset-2 focus-visible:outline-athena-500 disabled:cursor-not-allowed disabled:opacity-50'

type RetryButtonProps = Omit<ButtonHTMLAttributes<HTMLButtonElement>, 'onClick'> & {
  onClick?: (event: MouseEvent<HTMLButtonElement>) => void | Promise<unknown>
}

/** Return the recovery promise; the resource owner remains responsible for error feedback. */
export default function RetryButton({ children = 'Retry', className = 'text-sm', onClick, disabled, ...props }: RetryButtonProps) {
  const [pending, setPending] = useState(false)
  return createElement('button', {
    ...props,
    type: 'button',
    disabled: disabled || pending,
    'aria-busy': pending || props['aria-busy'],
    onClick: (event: MouseEvent<HTMLButtonElement>) => {
      if (disabled || pending) return
      const request = onClick?.(event)
      if (!request) return
      setPending(true)
      void request.then(
        () => setPending(false),
        () => setPending(false),
      )
    },
    className: `${recoveryActionClassName} ${className}`,
  }, children)
}
