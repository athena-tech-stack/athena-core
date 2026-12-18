import { lazy, Suspense, type ComponentType } from 'react'
import { act, render, screen } from '@testing-library/react'
import { describe, expect, it, vi } from 'vitest'

import StaleChunkRecoveryReady from '@/components/StaleChunkRecoveryReady'
import { reloadOnceForVitePreloadError } from '../staleChunkReload'

describe('stale chunk recovery', () => {
  it('reloads only once while a Vite preload failure is unresolved', () => {
    const values = new Map<string, string>()
    const storage = {
      getItem: (key: string) => values.get(key) ?? null,
      setItem: (key: string, value: string) => values.set(key, value),
    }
    const reload = vi.fn()
    expect(reloadOnceForVitePreloadError(storage, reload)).toBe(true)
    expect(reloadOnceForVitePreloadError(storage, reload)).toBe(false)
    expect(reload).toHaveBeenCalledTimes(1)
  })

  it('re-arms recovery only after the replacement route renders', async () => {
    window.sessionStorage.clear()
    const reload = vi.fn()
    let resolveRoute!: (module: { default: ComponentType }) => void
    const LazyRoute = lazy(() => new Promise<{ default: ComponentType }>((resolve) => {
      resolveRoute = resolve
    }))

    expect(reloadOnceForVitePreloadError(window.sessionStorage, reload)).toBe(true)

    render(
      <Suspense fallback={<div>loading</div>}>
        <LazyRoute />
        <StaleChunkRecoveryReady />
      </Suspense>,
    )

    expect(screen.getByText('loading')).toBeInTheDocument()
    expect(reloadOnceForVitePreloadError(window.sessionStorage, reload)).toBe(false)

    await act(async () => {
      resolveRoute({ default: () => <div>ready</div> })
    })

    expect(await screen.findByText('ready')).toBeInTheDocument()
    expect(reloadOnceForVitePreloadError(window.sessionStorage, reload)).toBe(true)
    expect(reload).toHaveBeenCalledTimes(2)
    window.sessionStorage.clear()
  })
})
