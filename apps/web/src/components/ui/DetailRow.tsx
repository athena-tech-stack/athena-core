import type { ReactNode } from 'react'

export default function DetailRow({
  label,
  children,
  align = 'baseline',
}: {
  label: string
  children: ReactNode
  align?: 'baseline' | 'center' | 'start'
}) {
  return (
    <div className={`grid grid-cols-[6rem_minmax(0,1fr)] gap-2 py-1.5 text-xs ${
      align === 'center' ? 'items-center' : align === 'start' ? 'items-start' : 'items-baseline'
    }`}>
      <span className={`text-fg-muted ${align === 'start' ? 'flex min-h-6 items-center' : ''}`}>{label}</span>
      <div className="min-w-0 text-fg">{children}</div>
    </div>
  )
}
