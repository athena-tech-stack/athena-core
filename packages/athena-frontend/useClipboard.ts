import { useLayoutEffect, useRef, useState } from 'react'

type CopyStatus = 'idle' | 'pending' | 'copied' | 'failed'

export function useClipboard(value: string, feedbackMs = 2000) {
  const [status, setStatus] = useState<CopyStatus>('idle')
  const lifetime = useRef(0)
  const timer = useRef<ReturnType<typeof setTimeout>>()
  useLayoutEffect(() => {
    lifetime.current += 1
    setStatus('idle')
    return () => {
      lifetime.current += 1
      clearTimeout(timer.current)
    }
  }, [value, feedbackMs])

  const copy = async () => {
    const attempt = ++lifetime.current
    clearTimeout(timer.current)
    setStatus('pending')
    let result: CopyStatus
    try {
      if (!navigator.clipboard?.writeText) throw new Error('Clipboard unavailable')
      await navigator.clipboard.writeText(value)
      result = 'copied'
    } catch {
      result = 'failed'
    }
    if (attempt !== lifetime.current) return
    setStatus(result)
    timer.current = setTimeout(() => {
      if (attempt === lifetime.current) setStatus('idle')
    }, feedbackMs)
  }
  return {
    status,
    copied: status === 'copied',
    failed: status === 'failed',
    copy,
    label: (idleLabel = 'Copy to clipboard', successLabel = 'Copied') => status === 'failed' ? 'Copy failed—try again' : status === 'copied' ? successLabel : idleLabel,
  }
}
