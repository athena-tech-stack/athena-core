import type { HTMLAttributes } from 'react'
import { cn } from '@/utils/cn'

export const RUN_PANE_CONTROL_HEIGHT = 'h-[30px]'

/** Shared row height: a 30px compact control, 12px above/below, and the divider. */
export default function RunPaneHeader({
  className,
  divider = true,
  ...props
}: HTMLAttributes<HTMLDivElement> & { divider?: boolean }) {
  return (
    <div
      {...props}
      className={cn('flex h-[55px] min-w-0 shrink-0 items-center gap-3 border-b px-4', divider ? 'border-line' : 'border-transparent', className)}
    />
  )
}
