import type { ReactNode } from 'react'

interface RunPopupContainerProps {
  ariaLabel: string
  rightOffset: number
  children: ReactNode
}

export default function RunPopupContainer({
  ariaLabel,
  rightOffset,
  children,
}: RunPopupContainerProps) {
  return (
    <section
      aria-label={ariaLabel}
      className="agent-panel-motion absolute inset-0 z-20 flex min-h-0 flex-col bg-bg animate-fade-in"
      style={{ right: rightOffset }}
    >
      <div className="min-h-0 flex-1 overflow-auto">
        {children}
      </div>
    </section>
  )
}
