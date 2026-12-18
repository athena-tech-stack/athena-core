/** Equal jitter keeps retries spread out even after reaching the delay cap. */
export function streamRetryDelay(attempt: number, initialDelay = 1000, maxDelay = 30000): number {
  const exponent = Math.min(Math.max(attempt - 1, 0), 30)
  const ceiling = Math.min(initialDelay * 2 ** exponent, maxDelay)
  return Math.round(ceiling / 2 + Math.random() * ceiling / 2)
}

export function waitForStreamRetry(milliseconds: number, signal: AbortSignal): Promise<void> {
  if (signal.aborted) return Promise.resolve()
  return new Promise((resolve) => {
    const finish = () => {
      clearTimeout(timer)
      signal.removeEventListener('abort', finish)
      resolve()
    }
    const timer = setTimeout(finish, milliseconds)
    signal.addEventListener('abort', finish, { once: true })
  })
}
