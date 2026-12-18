import type { ReactNode } from 'react'

export default function DetailHeader({
  icon,
  title,
  titleTooltip,
  action,
}: {
  icon: ReactNode
  title: string
  titleTooltip?: string
  action?: ReactNode
}) {
  return (
    <header className="sticky top-0 z-10 flex items-center gap-3 border-b border-line bg-bg/95 px-5 py-4 backdrop-blur">
      <div className="flex min-w-0 flex-1 items-center gap-2">
        {icon}
        <h2 className="truncate text-xl font-medium text-fg" title={titleTooltip ?? title}>
          {title}
        </h2>
      </div>
      {action}
    </header>
  )
}
