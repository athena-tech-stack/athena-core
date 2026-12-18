import { useEffect, useRef, useState } from 'react'

export const WEB_MODAL_EXIT_DURATION_MS = 180

function prefersReducedMotion(): boolean {
  if (typeof window === 'undefined' || typeof window.matchMedia !== 'function') {
    return false
  }
  return window.matchMedia('(prefers-reduced-motion: reduce)').matches
}
export function usePrefersReducedMotion() {
  const [reducedMotion, setReducedMotion] = useState(prefersReducedMotion)

  useEffect(() => {
    if (typeof window === 'undefined' || typeof window.matchMedia !== 'function') {
      return
    }

    const mediaQuery = window.matchMedia('(prefers-reduced-motion: reduce)')
    const handleChange = () => {
      setReducedMotion(mediaQuery.matches)
    }

    handleChange()

    if (typeof mediaQuery.addEventListener === 'function') {
      mediaQuery.addEventListener('change', handleChange)
      return () => mediaQuery.removeEventListener('change', handleChange)
    }

    mediaQuery.addListener(handleChange)
    return () => mediaQuery.removeListener(handleChange)
  }, [])

  return reducedMotion
}

export function useModalPresence(
  open: boolean,
  onExited?: () => void,
  exitDurationMs = WEB_MODAL_EXIT_DURATION_MS,
) {
  const reducedMotion = usePrefersReducedMotion()
  const [isPresent, setIsPresent] = useState(open)
  const onExitedRef = useRef(onExited)

  onExitedRef.current = onExited

  useEffect(() => {
    if (open) {
      setIsPresent(true)
      return
    }

    if (!isPresent) return

    const timeout = window.setTimeout(() => {
      setIsPresent(false)
      onExitedRef.current?.()
    }, reducedMotion ? 0 : exitDurationMs)

    return () => {
      window.clearTimeout(timeout)
    }
  }, [exitDurationMs, isPresent, open, reducedMotion])

  return {
    isMounted: open || isPresent,
    isClosing: !open && isPresent,
  }
}

let bodyScrollLockCount = 0
let previousBodyOverflow = ''
let previousBodyPaddingRight = ''

export function useBodyScrollLock(locked: boolean) {
  useEffect(() => {
    if (!locked || typeof document === 'undefined') return

    if (bodyScrollLockCount === 0) {
      const scrollbarWidth = Math.max(0, window.innerWidth - document.documentElement.clientWidth)
      const currentPaddingRight = Number.parseFloat(window.getComputedStyle(document.body).paddingRight) || 0

      previousBodyOverflow = document.body.style.overflow
      previousBodyPaddingRight = document.body.style.paddingRight
      if (scrollbarWidth > 0) {
        document.body.style.paddingRight = `${currentPaddingRight + scrollbarWidth}px`
      }
      document.body.style.overflow = 'hidden'
    }

    bodyScrollLockCount += 1

    return () => {
      bodyScrollLockCount = Math.max(0, bodyScrollLockCount - 1)
      if (bodyScrollLockCount === 0) {
        document.body.style.overflow = previousBodyOverflow
        document.body.style.paddingRight = previousBodyPaddingRight
        previousBodyOverflow = ''
        previousBodyPaddingRight = ''
      }
    }
  }, [locked])
}
