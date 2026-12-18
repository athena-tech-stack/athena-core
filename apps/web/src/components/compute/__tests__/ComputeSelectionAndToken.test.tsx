import { act, fireEvent, render, renderHook, screen } from '@testing-library/react'

import { OneTimeTokenBlock } from '../OneTimeTokenBlock'
import { useComputeEndpointSelection } from '../useComputeEndpointSelection'

describe('useComputeEndpointSelection', () => {
  it('toggles, clears, and resets endpoint selection when the lab changes', () => {
    const { result, rerender } = renderHook(
      ({ labId }) => useComputeEndpointSelection(labId),
      { initialProps: { labId: 'lab-a' } },
    )

    act(() => result.current.selectEndpoint('endpoint-1'))
    expect(result.current.selectedEndpointId).toBe('endpoint-1')
    act(() => result.current.selectEndpoint('endpoint-1'))
    expect(result.current.selectedEndpointId).toBeNull()
    act(() => result.current.selectEndpoint('endpoint-2'))
    act(() => result.current.clearEndpoint())
    expect(result.current.selectedEndpointId).toBeNull()
    act(() => result.current.selectEndpoint('endpoint-3'))
    rerender({ labId: 'lab-b' })
    expect(result.current.selectedEndpointId).toBeNull()
  })
})

describe('OneTimeTokenBlock', () => {
  beforeEach(() => {
    vi.useFakeTimers()
  })

  afterEach(() => {
    vi.useRealTimers()
    vi.restoreAllMocks()
  })

  it('copies the transient token and resets the acknowledgement', async () => {
    const writeText = vi.fn().mockResolvedValue(undefined)
    Object.defineProperty(navigator, 'clipboard', {
      configurable: true,
      value: { writeText },
    })
    render(<OneTimeTokenBlock token="secret-once" />)

    const button = screen.getByRole('button', { name: 'Copy token' })
    fireEvent.click(button)
    await act(async () => Promise.resolve())
    expect(writeText).toHaveBeenCalledWith('secret-once')
    expect(button.querySelector('.lucide-check')).not.toBeNull()

    act(() => vi.advanceTimersByTime(2000))
    expect(button.querySelector('.lucide-copy')).not.toBeNull()
  })

  it('shows retryable failure for unavailable and rejected writes', async () => {
    Object.defineProperty(navigator, 'clipboard', { configurable: true, value: undefined })
    const { rerender } = render(<OneTimeTokenBlock token="first" />)
    fireEvent.click(screen.getByRole('button', { name: 'Copy token' }))
    expect(screen.getByRole('button', { name: 'Copy failed—try again' }).querySelector('.lucide-x')).not.toBeNull()

    const writeText = vi.fn().mockRejectedValue(new Error('denied'))
    Object.defineProperty(navigator, 'clipboard', {
      configurable: true,
      value: { writeText },
    })
    rerender(<OneTimeTokenBlock token="second" />)
    fireEvent.click(screen.getByRole('button', { name: 'Copy token' }))
    await act(async () => Promise.resolve())
    expect(writeText).toHaveBeenCalledWith('second')
    expect(screen.getByRole('button', { name: 'Copy failed—try again' }).querySelector('.lucide-x')).not.toBeNull()
  })

  it('clears a pending reset timer when it unmounts', async () => {
    const clearTimeoutSpy = vi.spyOn(window, 'clearTimeout')
    Object.defineProperty(navigator, 'clipboard', {
      configurable: true,
      value: { writeText: vi.fn().mockResolvedValue(undefined) },
    })
    const view = render(<OneTimeTokenBlock token="secret-once" />)
    fireEvent.click(screen.getByRole('button', { name: 'Copy token' }))
    await act(async () => Promise.resolve())
    view.unmount()
    expect(clearTimeoutSpy).toHaveBeenCalled()
  })
})
