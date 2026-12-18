import { render, screen } from '@testing-library/react'
import { beforeEach, describe, expect, it, vi } from 'vitest'

import { ConnectionStatusIndicator } from '@/components/ConnectionStatusIndicator'
import type { RealTimeConnectionState } from '@/context/RealTimeContext'

const realtime = vi.hoisted(() => ({
  connectionState: {
    phase: 'idle',
    error: null,
    retryAttempt: 0,
  } as RealTimeConnectionState,
  activeRunIds: ['run-a'],
  reconnect: vi.fn(),
}))

vi.mock('@/context/RealTimeContext', () => ({
  useRealTime: () => realtime,
}))

describe('ConnectionStatusIndicator', () => {
  beforeEach(() => {
    realtime.activeRunIds = ['run-a']
    realtime.connectionState = { phase: 'idle', error: null, retryAttempt: 0 }
  })

  it.each([
    ['connecting', 'Connecting'],
    ['connected', 'Live'],
    ['retrying', 'Reconnecting'],
  ] as const)('renders the %s phase distinctly', (phase, label) => {
    realtime.connectionState = {
      phase,
      error: phase === 'terminal' ? 'permission denied' : null,
      retryAttempt: phase === 'retrying' ? 3 : 0,
    }

    render(<ConnectionStatusIndicator showLabel />)

    expect(screen.getByText(label)).toBeInTheDocument()
  })

  it('does not present the neutral idle phase as a disconnection', () => {
    const { container } = render(<ConnectionStatusIndicator showLabel />)
    expect(container).toBeEmptyDOMElement()
  })

  it('does not expose terminal watch failures as a user-driven retry action', () => {
    realtime.connectionState = {
      phase: 'terminal',
      error: 'permission denied',
      retryAttempt: 0,
    }
    const { container } = render(<ConnectionStatusIndicator />)
    expect(container).toBeEmptyDOMElement()
  })

  it('stays hidden without an active Run scope', () => {
    realtime.activeRunIds = []
    const { container } = render(<ConnectionStatusIndicator showLabel />)
    expect(container).toBeEmptyDOMElement()
  })
})
