import { Search, X } from 'lucide-react'

import { cn } from '@/utils/cn'

interface CompactSearchFieldProps {
  value: string
  onChange: (value: string) => void
  placeholder: string
  autoFocus?: boolean
  tone?: 'athena' | 'emerald' | 'purple'
  className?: string
}

const FOCUS_TONE_CLASS = {
  athena: 'focus:border-athena-500/60 focus:ring-athena-500',
  emerald: 'focus:border-emerald-400/60 focus:ring-emerald-400',
  purple: 'focus:border-purple-400/60 focus:ring-purple-400',
} as const

export default function CompactSearchField({
  value,
  onChange,
  placeholder,
  autoFocus = false,
  tone = 'athena',
  className,
}: CompactSearchFieldProps) {
  return (
    <div className={cn('relative', className)}>
      <Search
        aria-hidden="true"
        className="absolute left-2.5 top-1/2 h-3.5 w-3.5 -translate-y-1/2 text-fg-subtle"
      />
      <input
        type="text"
        value={value}
        onChange={(event) => onChange(event.target.value)}
        placeholder={placeholder}
        autoFocus={autoFocus}
        className={cn(
          'w-full rounded-md border border-line bg-bg-secondary py-1.5 pl-8 pr-8 text-xs text-fg outline-none placeholder:text-fg-subtle focus:ring-1',
          FOCUS_TONE_CLASS[tone],
        )}
      />
      {value ? (
        <button
          type="button"
          onClick={() => onChange('')}
          aria-label="Clear search"
          className="absolute right-2.5 top-1/2 -translate-y-1/2 text-fg-subtle transition-colors hover:text-fg"
        >
          <X aria-hidden="true" className="h-3 w-3" />
        </button>
      ) : null}
    </div>
  )
}
