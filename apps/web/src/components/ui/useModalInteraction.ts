import { useContext, useLayoutEffect, useRef, useState } from 'react'
import { activeElement, ModalInteractionContext, registerModal, type ModalInteraction } from './modalInteraction'

export function useModalInteraction(
  present: boolean,
  open: boolean,
  onClose: () => void,
  onEscapeKeyDown?: (event: KeyboardEvent) => void,
) {
  const parent = useContext(ModalInteractionContext)
  const surface = useRef<HTMLDivElement>(null)
  const [scope] = useState<ModalInteraction>(() => ({ parent, surface, opener: null, lastFocus: null, escape: () => {} }))
  // Capture before descendants commit autoFocus, including conditional mounts.
  // The snapshot has no global effects until this render commits.
  const [capture, setCapture] = useState(() => ({ present, opener: present ? activeElement() : null }))
  if (capture.present !== present) setCapture({ present, opener: present ? activeElement() : null })

  useLayoutEffect(() => {
    scope.escape = (event) => {
      if (open) onEscapeKeyDown?.(event)
      if (!event.defaultPrevented) {
        event.preventDefault()
        if (open) onClose()
      }
    }
  })
  useLayoutEffect(() => {
    if (!present) return
    scope.opener = capture.opener
    return registerModal(scope)
  }, [present, scope, capture.opener])
  return scope
}
