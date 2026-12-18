import type { ReactNode } from 'react'
import type { LucideIcon } from 'lucide-react'
import CanvasBackground from './CanvasBackground'
import StateView from './StateView'

/** Empty graph message; overlays keep the existing canvas and its viewport. */
export default function CanvasEmptyState({ icon, title, description, action, overlay = false }: {
  icon: LucideIcon
  title: string
  description?: ReactNode
  action?: ReactNode
  overlay?: boolean
}) {
  return (
    <div
      className={`${overlay ? 'absolute inset-0' : 'relative isolate h-full w-full flex-1 bg-bg'} pointer-events-none`}
    >
      {!overlay && <CanvasBackground standalone />}
      <StateView kind="empty" scope="canvas" icon={icon} title={title} description={description}
        action={action} className="[&_button]:pointer-events-auto [&_a]:pointer-events-auto" />
    </div>
  )
}
