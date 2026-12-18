import { act, fireEvent, render, screen } from '@testing-library/react'
import { describe, expect, it, vi } from 'vitest'
import ReadFailure from '@athena/frontend/ReadFailure'
import RetryButton from '@athena/frontend/RetryButton'
import CollectionState from '../CollectionState'

describe('recovery request lifecycle', () => {
  for (const surface of ['button', 'read failure', 'collection'] as const) {
    it.each(['resolve', 'reject'] as const)(`${surface} blocks repeated clicks until the request settles (%s)`, async outcome => {
      let resolve!: () => void
      let reject!: (reason: Error) => void
      const request = new Promise<void>((yes, no) => { resolve = yes; reject = no })
      const retry = vi.fn(() => request)
      render(surface === 'button'
        ? <RetryButton onClick={retry} />
        : surface === 'read failure'
          ? <ReadFailure message="Unavailable" onRetry={retry} />
          : <CollectionState kind="error" title="Unavailable" onRetry={retry} />)

      const button = screen.getByRole('button', { name: 'Retry' })
      fireEvent.click(button)
      expect(button).toBeDisabled()
      expect(button).toHaveAttribute('aria-busy', 'true')
      fireEvent.click(button)
      expect(retry).toHaveBeenCalledTimes(1)

      await act(async () => {
        if (outcome === 'resolve') resolve()
        else reject(new Error('Unavailable'))
        await request.catch(() => undefined)
      })
      expect(button).toBeEnabled()
      expect(button).not.toHaveAttribute('aria-busy', 'true')
    })
  }

  it('honors an externally disabled action', () => {
    const retry = vi.fn()
    render(<RetryButton disabled onClick={retry} />)
    fireEvent.click(screen.getByRole('button', { name: 'Retry' }))
    expect(retry).not.toHaveBeenCalled()
  })
})
