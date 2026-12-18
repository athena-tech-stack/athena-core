import { afterEach, describe, expect, it, vi } from 'vitest'
import { streamRetryDelay, waitForStreamRetry } from '../streamRetry'

afterEach(() => { vi.useRealTimers(); vi.restoreAllMocks() })

describe('stream retry mechanics', () => {
  it('keeps jitter at the cap after an arbitrarily long outage', () => {
    vi.spyOn(Math, 'random').mockReturnValue(0)
    expect(streamRetryDelay(1)).toBe(500)
    expect(streamRetryDelay(1000)).toBe(15000)
    vi.mocked(Math.random).mockReturnValue(0.8)
    expect(streamRetryDelay(1000)).toBe(27000)
    expect(streamRetryDelay(1000, 10, 100)).toBe(90)
  })

  it('cancels a pending wait and does not schedule an already aborted wait', async () => {
    vi.useFakeTimers()
    const controller = new AbortController()
    const waiting = waitForStreamRetry(30000, controller.signal)
    expect(vi.getTimerCount()).toBe(1)
    controller.abort()
    await waiting
    expect(vi.getTimerCount()).toBe(0)
    await waitForStreamRetry(30000, controller.signal)
    expect(vi.getTimerCount()).toBe(0)
  })
})
