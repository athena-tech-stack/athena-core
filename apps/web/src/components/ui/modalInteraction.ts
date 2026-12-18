import { createContext, type RefObject } from 'react'

export interface ModalInteraction {
  parent: ModalInteraction | null
  surface: RefObject<HTMLDivElement>
  opener: HTMLElement | null
  lastFocus: HTMLElement | null
  escape: (event: KeyboardEvent) => void
}

interface ModalPopup {
  owner: ModalInteraction | null
  trigger: RefObject<HTMLButtonElement>
  menu: RefObject<HTMLDivElement>
  dismiss: (returnFocus: boolean) => void
}

export const ModalInteractionContext = createContext<ModalInteraction | null>(null)
const modals: ModalInteraction[] = []
const popups: ModalPopup[] = []
const inertElements = new Set<HTMLElement>()
let observer: MutationObserver | undefined

export function activeElement() {
  return typeof document !== 'undefined' && document.activeElement instanceof HTMLElement
    ? document.activeElement : null
}

function topModal() { return modals[modals.length - 1] }
function topPopup() { return [...popups].reverse().find((popup) => popup.owner === (topModal() ?? null)) }

function roots(modal: ModalInteraction) {
  return [modal.surface.current, ...popups.filter((popup) => popup.owner === modal).map((popup) => popup.menu.current)]
    .filter((element): element is HTMLDivElement => element !== null)
}

function contains(modal: ModalInteraction, target: Node | null) {
  return roots(modal).some((root) => root.contains(target))
}

function canFocus(element: HTMLElement) {
  if (!element.isConnected || element.matches(':disabled') || element.closest('[inert], [hidden]')) return false
  for (let parent: HTMLElement | null = element; parent; parent = parent.parentElement) {
    const style = getComputedStyle(parent)
    if (style.display === 'none' || style.visibility === 'hidden') return false
  }
  return true
}

export function focusableElements(root: HTMLElement) {
  return Array.from(root.querySelectorAll<HTMLElement>(
    'button, [href], input, select, textarea, [tabindex], [contenteditable="true"], iframe',
  )).filter((element) => element.tabIndex >= 0 && canFocus(element))
}

function focusInside(modal: ModalInteraction) {
  const last = modal.lastFocus
  if (last && contains(modal, last) && canFocus(last)) {
    last.focus({ preventScroll: true })
  } else {
    modal.surface.current?.focus({ preventScroll: true })
  }
}

// Only siblings of the active surface/owned portals become inert. Ancestors
// (including the clickable backdrop) stay interactive, even for inline shells.
function updateInert() {
  for (const element of inertElements) element.removeAttribute('inert')
  inertElements.clear()
  const modal = topModal()
  if (!modal) return
  const allowed = roots(modal)
  const visit = (parent: HTMLElement) => {
    for (const child of Array.from(parent.children)) {
      if (!(child instanceof HTMLElement) || allowed.includes(child as HTMLDivElement)) continue
      if (allowed.some((root) => child.contains(root))) visit(child)
      else if (!child.hasAttribute('inert')) {
        inertElements.add(child)
        child.setAttribute('inert', '')
      }
    }
  }
  visit(document.body)
}

function trapTab(event: KeyboardEvent, modal: ModalInteraction) {
  const items = roots(modal).flatMap(focusableElements)
  const current = activeElement()
  const index = items.indexOf(current!)
  if (items.length === 0 || index === -1 || (event.shiftKey ? index === 0 : index === items.length - 1)) {
    event.preventDefault()
    const next = event.shiftKey ? items[items.length - 1] : items[0]
    ;(next ?? modal.surface.current)?.focus()
  }
}

function handleKeyDown(event: KeyboardEvent) {
  const modal = topModal()
  const popup = topPopup()
  if (event.key === 'Escape' && (popup || modal)) {
    if (popup) { event.preventDefault(); popup.dismiss(true) }
    else modal!.escape(event)
    event.stopPropagation()
    event.stopImmediatePropagation()
  } else if (event.key === 'Tab') {
    // Resume the ordinary Tab order at the trigger, not at a body portal.
    if (popup) {
      const items = (modal ? roots(modal).flatMap(focusableElements) : focusableElements(document.body))
        .filter((element) => !popup.menu.current?.contains(element))
      const index = items.indexOf(popup.trigger.current!)
      const adjacent = index + (event.shiftKey ? -1 : 1)
      if (!modal && (adjacent < 0 || adjacent >= items.length)) {
        popup.dismiss(true)
        return // At the page boundary, allow the browser to leave the document.
      }
      event.preventDefault()
      popup.dismiss(false)
      const next = (adjacent + items.length) % items.length
      ;(items[next] ?? modal?.surface.current)?.focus()
    } else if (modal) trapTab(event, modal)
  }
}

function handleFocus(event: FocusEvent) {
  const target = event.target as HTMLElement
  const popup = topPopup()
  if (popup && !popup.menu.current?.contains(target) && !popup.trigger.current?.contains(target)) popup.dismiss(false)
  const modal = topModal()
  if (!modal) return
  if (contains(modal, target)) modal.lastFocus = target
  // A child's React autoFocus runs before its parent's layout registration.
  // Let that new surface finish mounting before enforcing its own boundary.
  else if (!target.closest('[data-modal-surface]')) focusInside(modal)
  else if (modals.some((other) => other.surface.current?.contains(target))) focusInside(modal)
}

function handlePointer(event: MouseEvent) {
  const popup = topPopup()
  const target = event.target as Node
  if (popup && !popup.menu.current?.contains(target) && !popup.trigger.current?.contains(target)) popup.dismiss(false)
}

function syncListeners() {
  document.removeEventListener('keydown', handleKeyDown, true)
  document.removeEventListener('focusin', handleFocus, true)
  document.removeEventListener('mousedown', handlePointer, true)
  observer?.disconnect()
  if (modals.length || popups.length) {
    document.addEventListener('keydown', handleKeyDown, true)
    document.addEventListener('focusin', handleFocus, true)
    document.addEventListener('mousedown', handlePointer, true)
    observer ??= new MutationObserver(updateInert)
    observer.observe(document.body, { childList: true, subtree: true })
  }
  updateInert()
}

export function registerModal(modal: ModalInteraction) {
  // Layout effects mount child-first; put a parent below its registered children.
  const childIndex = modals.findIndex((other) => {
    for (let parent = other.parent; parent; parent = parent.parent) if (parent === modal) return true
    return false
  })
  modals.splice(childIndex < 0 ? modals.length : childIndex, 0, modal)
  syncListeners()
  if (topModal() === modal) {
    if (contains(modal, activeElement())) modal.lastFocus = activeElement()
    else focusInside(modal)
  }
  return () => {
    const wasTop = topModal() === modal
    modals.splice(modals.indexOf(modal), 1)
    syncListeners()
    if (!wasTop) return
    const next = topModal()
    const opener = modal.opener
    if (opener && canFocus(opener) && (!next || contains(next, opener))) {
      opener.focus({ preventScroll: true })
    } else if (next) focusInside(next)
  }
}

export function registerModalPopup(popup: ModalPopup) {
  for (const previous of popups.filter((entry) => entry.owner === popup.owner)) previous.dismiss(false)
  popups.push(popup)
  syncListeners()
  return () => {
    popups.splice(popups.indexOf(popup), 1)
    syncListeners()
  }
}
