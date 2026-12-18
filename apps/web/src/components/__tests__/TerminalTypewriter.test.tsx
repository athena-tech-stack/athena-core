import { act, render, screen } from '@testing-library/react'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import TerminalTypewriter from '../TerminalTypewriter'

describe('TerminalTypewriter', () => {
  beforeEach(() => {
    vi.useFakeTimers()
  })

  afterEach(() => {
    vi.clearAllTimers()
    vi.useRealTimers()
  })

  it('renders a sizing element using the longest command', () => {
    render(
      <TerminalTypewriter
        commands={['short', 'this is the longest command in the set']}
        loop={false}
      />,
    )

    expect(screen.getByTestId('terminal-typewriter-sizer')).toHaveTextContent(
      'this is the longest command in the set',
    )
  })

  it('continues advancing the typing animation', () => {
    render(
      <TerminalTypewriter
        commands={['abc']}
        loop={false}
        typingSpeed={20}
      />,
    )

    const liveText = screen.getByTestId('terminal-typewriter-live-text')

    expect(liveText).toHaveTextContent('')

    act(() => {
      vi.advanceTimersByTime(20)
    })
    expect(liveText).toHaveTextContent('a')

    act(() => {
      vi.advanceTimersByTime(20)
    })
    expect(liveText).toHaveTextContent('ab')

    act(() => {
      vi.advanceTimersByTime(20)
    })
    expect(liveText).toHaveTextContent('abc')
  })
})
