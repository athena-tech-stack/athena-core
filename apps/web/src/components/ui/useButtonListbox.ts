import { type KeyboardEvent, useCallback, useContext, useLayoutEffect, useRef } from 'react'
import { ModalInteractionContext, registerModalPopup } from './modalInteraction'

// Interaction only: callers retain selection, loading and popup geometry.
export function useButtonListbox(open: boolean, onClose: () => void, onOpen: () => void) {
  const owner = useContext(ModalInteractionContext)
  const triggerRef = useRef<HTMLButtonElement>(null)
  const menuRef = useRef<HTMLDivElement | null>(null)
  // Ref detachment happens before layout cleanup. Restore while the focused
  // option still exists, including selection settled by an async branch owner.
  const attachMenu = useCallback((node: HTMLDivElement | null) => {
    if (!node && menuRef.current?.contains(document.activeElement)) triggerRef.current?.focus()
    menuRef.current = node
  }, [])
  const closeRef = useRef(onClose)
  const initialized = useRef(false)
  const fromEnd = useRef(false)
  closeRef.current = onClose
  const dismiss = (returnFocus: boolean) => {
    if (returnFocus && triggerRef.current?.isConnected) triggerRef.current.focus()
    closeRef.current()
  }
  const dismissRef = useRef(dismiss)
  dismissRef.current = dismiss

  useLayoutEffect(() => {
    if (!open) { initialized.current = false; return }
    const unregister = registerModalPopup({ owner, trigger: triggerRef, menu: menuRef, dismiss: (restore) => dismissRef.current(restore) })
    return unregister
  }, [open, owner])

  const options = () => Array.from(menuRef.current?.querySelectorAll<HTMLButtonElement>('[role="option"]:not(:disabled)') ?? [])
  useLayoutEffect(() => {
    if (!open || !menuRef.current || initialized.current) return
    initialized.current = true
    const items = options()
    const selected = items.find((item) => item.getAttribute('aria-selected') === 'true')
    ;(selected ?? (fromEnd.current ? items[items.length - 1] : items[0]) ?? menuRef.current).focus({ preventScroll: true })
    fromEnd.current = false
  })

  const onTriggerKeyDown = (event: KeyboardEvent) => {
    if (event.key !== 'ArrowDown' && event.key !== 'ArrowUp') return
    event.preventDefault()
    fromEnd.current = event.key === 'ArrowUp'
    if (!open) onOpen()
    else (options()[0] ?? menuRef.current)?.focus()
  }
  const onMenuKeyDown = (event: KeyboardEvent) => {
    if (!['ArrowDown', 'ArrowUp', 'Home', 'End'].includes(event.key)) return
    event.preventDefault()
    const items = options()
    const index = items.indexOf(document.activeElement as HTMLButtonElement)
    const next = event.key === 'Home' ? 0 : event.key === 'End' ? items.length - 1
      : (index + (event.key === 'ArrowDown' ? 1 : -1) + items.length) % items.length
    items[next]?.focus()
  }
  return { triggerRef, menuRef: attachMenu, onTriggerKeyDown, onMenuKeyDown, dismiss }
}
