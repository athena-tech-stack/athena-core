import { type RefObject, useLayoutEffect, useState } from 'react'

export function useDropdownPosition(open: boolean, trigger: RefObject<HTMLElement>, preferredMaxHeight: number) {
  const [position, setPosition] = useState<{ left: number; top?: number; bottom?: number; width: number; maxHeight: number } | null>(null)
  useLayoutEffect(() => {
    if (!open) { setPosition(null); return }
    const update = () => {
      const rect = trigger.current?.getBoundingClientRect()
      if (!rect) return
      const gap = 4
      const viewportPadding = 12
      const spaceBelow = window.innerHeight - rect.bottom - viewportPadding
      const spaceAbove = rect.top - viewportPadding
      const above = spaceBelow < 120 && spaceAbove > spaceBelow
      setPosition({
        left: rect.left,
        top: above ? undefined : rect.bottom + gap,
        bottom: above ? window.innerHeight - rect.top + gap : undefined,
        width: rect.width,
        maxHeight: Math.max(96, Math.min(preferredMaxHeight, (above ? spaceAbove : spaceBelow) - gap)),
      })
    }
    update()
    window.addEventListener('resize', update)
    window.addEventListener('scroll', update, true)
    return () => {
      window.removeEventListener('resize', update)
      window.removeEventListener('scroll', update, true)
    }
  }, [open, preferredMaxHeight, trigger])
  return position
}
