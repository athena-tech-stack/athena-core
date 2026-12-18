import { useLayoutEffect, useState, type RefObject } from 'react'
import { useSurfaceActive } from '@/context/SurfaceActivityContext'

interface DismissibleSurface {
  surface: RefObject<HTMLElement>
  onDismiss: () => void
  canDismiss?: () => boolean
}

const surfaces: DismissibleSurface[] = []

function activateFromInteraction(event: Event) {
  // The event path visits inner surfaces first. Portaled dialogs and menus
  // keep their own Escape handling and return focus to their owning surface.
  for (const node of event.composedPath()) {
    const index = surfaces.findIndex(entry => entry.surface.current === node)
    if (index < 0) continue
    surfaces.push(...surfaces.splice(index, 1))
    break
  }
}

function handleEscape(event: KeyboardEvent) {
  if (event.key !== 'Escape' || event.repeat || event.isComposing || event.defaultPrevented) return
  const entry = surfaces[surfaces.length - 1]
  const element = entry?.surface.current
  if (!element?.isConnected || element.closest('[hidden], [inert]') || entry.canDismiss?.() === false) return
  event.preventDefault()
  event.stopImmediatePropagation()
  entry.onDismiss()
}

function registerSurface(entry: DismissibleSurface) {
  surfaces.push(entry)
  if (surfaces.length === 1) {
    // Bubble last: focused controls, popups, and modal dialogs get first refusal.
    window.addEventListener('keydown', handleEscape)
    document.addEventListener('pointerdown', activateFromInteraction, true)
    document.addEventListener('focusin', activateFromInteraction, true)
    document.addEventListener('wheel', activateFromInteraction, { capture: true, passive: true })
  }
  return () => {
    surfaces.splice(surfaces.indexOf(entry), 1)
    if (surfaces.length) return
    window.removeEventListener('keydown', handleEscape)
    document.removeEventListener('pointerdown', activateFromInteraction, true)
    document.removeEventListener('focusin', activateFromInteraction, true)
    document.removeEventListener('wheel', activateFromInteraction, true)
  }
}

/** One Escape dismisses the most recently opened or used non-modal surface. */
export function useDismissibleSurface({ enabled, activationKey, surface, onDismiss, canDismiss }: DismissibleSurface & {
  enabled: boolean
  activationKey?: string | number
}) {
  const active = useSurfaceActive()
  const [entry] = useState<DismissibleSurface>(() => ({ surface, onDismiss, canDismiss }))
  useLayoutEffect(() => { Object.assign(entry, { surface, onDismiss, canDismiss }) })
  useLayoutEffect(() => {
    if (!active || !enabled) return
    return registerSurface(entry)
  }, [active, enabled, activationKey, entry])
}
