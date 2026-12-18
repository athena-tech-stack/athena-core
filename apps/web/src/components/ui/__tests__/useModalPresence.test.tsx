import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { cleanup, render } from '@testing-library/react'

import { useBodyScrollLock } from '../useModalPresence'

function ScrollLockProbe({ locked }: { locked: boolean }) {
  useBodyScrollLock(locked)
  return null
}

describe('useBodyScrollLock', () => {
  beforeEach(() => {
    document.body.style.overflow = ''
    document.body.style.paddingRight = ''
  })

  afterEach(() => {
    cleanup()
    vi.restoreAllMocks()
    document.body.style.overflow = ''
    document.body.style.paddingRight = ''
  })

  it('compensates for removed scrollbar width and restores previous body styles', () => {
    vi.spyOn(window, 'innerWidth', 'get').mockReturnValue(1000)
    vi.spyOn(document.documentElement, 'clientWidth', 'get').mockReturnValue(985)
    document.body.style.overflow = 'auto'
    document.body.style.paddingRight = '4px'

    const { unmount } = render(<ScrollLockProbe locked />)

    expect(document.body.style.overflow).toBe('hidden')
    expect(document.body.style.paddingRight).toBe('19px')

    unmount()

    expect(document.body.style.overflow).toBe('auto')
    expect(document.body.style.paddingRight).toBe('4px')
  })

  it('keeps compensation until the last nested lock releases', () => {
    vi.spyOn(window, 'innerWidth', 'get').mockReturnValue(1000)
    vi.spyOn(document.documentElement, 'clientWidth', 'get').mockReturnValue(980)

    const first = render(<ScrollLockProbe locked />)
    const second = render(<ScrollLockProbe locked />)

    expect(document.body.style.overflow).toBe('hidden')
    expect(document.body.style.paddingRight).toBe('20px')

    first.unmount()

    expect(document.body.style.overflow).toBe('hidden')
    expect(document.body.style.paddingRight).toBe('20px')

    second.unmount()

    expect(document.body.style.overflow).toBe('')
    expect(document.body.style.paddingRight).toBe('')
  })
})
