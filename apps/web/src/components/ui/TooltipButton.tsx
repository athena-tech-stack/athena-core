import { useSurfaceActive } from '@/context/SurfaceActivityContext'
import { type ReactNode, useId, useLayoutEffect, useRef, useState } from 'react'
import { createPortal } from 'react-dom'
import { Link } from 'react-router-dom'

export default function TooltipButton({ children, content, label, className = '', href, onClick }: {
  children: ReactNode
  content: ReactNode
  label?: string
  className?: string
  href?: string
  onClick?: () => void
}) {
  const active = useSurfaceActive()
  const id = useId()
  const trigger = useRef<HTMLButtonElement | HTMLAnchorElement | null>(null)
  const [open, setOpen] = useState(false)
  const [position, setPosition] = useState<{
    left: number; top?: number; bottom?: number; width: number
  } | null>(null)

  useLayoutEffect(() => {
    if (!active || !open) return
    const update = () => {
      const rect = trigger.current?.getBoundingClientRect()
      if (!rect) return
      const width = Math.min(320, window.innerWidth - 24)
      const above = window.innerHeight - rect.bottom < 160 && rect.top > 160
      setPosition({
        left: Math.max(12, Math.min(rect.left, window.innerWidth - width - 12)),
        top: above ? undefined : rect.bottom,
        bottom: above ? window.innerHeight - rect.top : undefined,
        width,
      })
    }
    update()
    window.addEventListener('resize', update)
    window.addEventListener('scroll', update, true)
    return () => {
      window.removeEventListener('resize', update)
      window.removeEventListener('scroll', update, true)
    }
  }, [active, open])

  return (
    <span
      className="inline-flex min-w-0 max-w-full shrink-0 align-bottom"
      onMouseEnter={() => setOpen(true)}
      onMouseLeave={() => {
        if (document.activeElement !== trigger.current) setOpen(false)
      }}
      onKeyDown={(event) => {
        if (event.key === 'Escape' && open) {
          event.stopPropagation()
          setOpen(false)
        }
      }}
    >
      {href ? (
        <Link
          ref={(element) => { trigger.current = element }} to={href}
          aria-label={label} aria-describedby={active && open ? id : undefined}
          className={`min-w-0 max-w-full rounded focus-visible:outline focus-visible:outline-2 focus-visible:outline-offset-2 ${className}`}
          onFocus={() => setOpen(true)} onBlur={() => setOpen(false)}
        >{children}</Link>
      ) : (
        <button
          ref={(element) => { trigger.current = element }} type="button"
          aria-label={label} aria-describedby={active && open ? id : undefined}
          className={`min-w-0 max-w-full rounded focus-visible:outline focus-visible:outline-2 focus-visible:outline-offset-2 ${className}`}
          onFocus={() => setOpen(true)} onBlur={() => setOpen(false)}
          onClick={() => { if (onClick) { setOpen(false); onClick() } else setOpen(true) }}
        >{children}</button>
      )}
      {active && open && position ? createPortal(
        <div className="fixed z-[100] py-1" style={position}>
          <div id={id} role="tooltip" className="break-words rounded-md border border-line bg-bg-secondary px-3 py-2 text-xs text-fg shadow-lg">
            {content}
          </div>
        </div>,
        document.body,
      ) : null}
    </span>
  )
}
