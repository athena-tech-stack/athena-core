import type { KeyboardEvent as ReactKeyboardEvent } from 'react'

import type { LabModelRoute } from '@/types'

export function isStopShortcutEvent(event: KeyboardEvent | ReactKeyboardEvent): boolean {
  return (event.ctrlKey || event.metaKey) && event.key.toLowerCase() === 'c'
}

export function hasSelectedText(): boolean {
  return Boolean(window.getSelection()?.toString())
}

export function targetIsEditable(target: EventTarget | null): boolean {
  if (!(target instanceof HTMLElement)) return false
  return (
    target instanceof HTMLInputElement
    || target instanceof HTMLTextAreaElement
    || target.isContentEditable
  )
}

export function focusElementWithoutScroll(element: HTMLElement | null): boolean {
  if (!element) return false
  try {
    element.focus({ preventScroll: true })
  } catch {
    element.focus()
  }
  return true
}

export function focusElementWithoutScrollAndReveal(element: HTMLElement | null): boolean {
  if (!element) return false
  if (!focusElementWithoutScroll(element)) return false
  element.scrollIntoView?.({ block: 'nearest', inline: 'nearest' })
  return true
}

export function consumeKeyboardEvent(
  event: Pick<ReactKeyboardEvent, 'preventDefault' | 'stopPropagation'>,
): void {
  event.preventDefault()
  event.stopPropagation()
}

export function isSelectableModel(model: Pick<LabModelRoute, 'selectable'>): boolean {
  return model.selectable
}

export function firstSelectableModelIndex(models: Pick<LabModelRoute, 'selectable'>[]): number {
  const index = models.findIndex(isSelectableModel)
  return index === -1 ? 0 : index
}

export function nextSelectableModelIndex(
  models: Pick<LabModelRoute, 'selectable'>[],
  currentIndex: number,
  direction: 1 | -1,
): number {
  if (models.length === 0) return 0

  if (!models.some(isSelectableModel)) {
    if (direction === 1) {
      return currentIndex < models.length - 1 ? currentIndex + 1 : 0
    }
    return currentIndex > 0 ? currentIndex - 1 : models.length - 1
  }

  for (let step = 1; step <= models.length; step += 1) {
    const nextIndex = (currentIndex + (direction * step) + models.length) % models.length
    if (isSelectableModel(models[nextIndex])) {
      return nextIndex
    }
  }

  return currentIndex
}

export function matchingModelRoutes(
  routes: LabModelRoute[],
  rawValue: string,
): LabModelRoute[] {
  const normalized = rawValue.trim().toLowerCase()
  if (!normalized) return []

  const exactRoute = routes.find((route) => route.id.toLowerCase() === normalized)
  if (exactRoute) return [exactRoute]

  return routes.filter((route) => (
    route.model.name.toLowerCase() === normalized
    || route.model.label.toLowerCase() === normalized
    || route.display_label.toLowerCase() === normalized
  ))
}

export const primaryActionButtonClass = 'rounded-lg bg-athena-500/20 px-4 py-2 text-xs font-medium text-athena-400 transition-colors hover:bg-athena-500/30 focus:outline-none focus-visible:bg-athena-500/32 focus-visible:text-athena-300 focus-visible:ring-2 focus-visible:ring-athena-500/45 focus-visible:ring-offset-2 focus-visible:ring-offset-bg'

export const secondaryActionButtonClass = 'rounded-lg border border-line bg-bg-secondary px-4 py-2 text-xs font-medium text-fg-muted transition-colors hover:text-fg focus:outline-none focus-visible:border-athena-500/45 focus-visible:text-fg focus-visible:ring-2 focus-visible:ring-athena-500/35 focus-visible:ring-offset-2 focus-visible:ring-offset-bg'
