import { render, screen } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { describe, expect, it, vi } from 'vitest'

import { SurfaceActivityProvider } from '@/context/SurfaceActivityContext'
import AgentListDropdown from '../AgentListDropdown'
import type { SessionTranscriptTab } from '../sessionPanelTypes'

function makeTranscript(overrides: Partial<SessionTranscriptTab> = {}): SessionTranscriptTab {
  return {
    id: 'agent-1',
    ordinal: 1,
    display_name: 'Agent 1',
    starter_preview: 'Empty agent',
    status: 'idle',
    is_open: true,
    pending_directive_count: 0,
    ...overrides,
  }
}

describe('AgentListDropdown', () => {
  it('opens on hover, formats rows as ordinal plus first line, and selects an agent', async () => {
    const user = userEvent.setup()
    const onSelect = vi.fn()
    const transcripts = [
      makeTranscript({ id: 'agent-1', ordinal: 1, starter_preview: 'Empty agent' }),
      makeTranscript({
        id: 'agent-2',
        ordinal: 2,
        display_name: 'Agent 2',
        starter_preview: 'Compare baseline vs tuned learning rate',
        status: 'processing',
      }),
    ]

    render(
      <SurfaceActivityProvider active>
        <AgentListDropdown
          transcripts={transcripts}
          selectedTranscriptId="agent-1"
          onSelect={onSelect}
          onCloseAgent={vi.fn()}
        />
      </SurfaceActivityProvider>,
    )

    expect(screen.queryByRole('menu', { name: 'Session agents' })).not.toBeInTheDocument()

    await user.hover(screen.getByRole('button', { name: 'All agents' }))
    expect(screen.getByRole('menu', { name: 'Session agents' })).toBeInTheDocument()
    expect(screen.getByRole('menuitemradio', { name: '1. New Agent' })).toHaveAttribute('aria-checked', 'true')

    await user.click(screen.getByRole('menuitemradio', { name: '2. Compare baseline vs tuned learning rate' }))
    expect(onSelect).toHaveBeenCalledWith('agent-2')
    expect(screen.queryByRole('menu', { name: 'Session agents' })).not.toBeInTheDocument()
  })

  it('supports closing idle agents, disables closing active agents, and dismisses on Escape', async () => {
    const user = userEvent.setup()
    const onCloseAgent = vi.fn()
    const transcripts = [
      makeTranscript({ id: 'agent-1', ordinal: 1, display_name: 'Agent 1', starter_preview: 'Investigate NaN loss' }),
      makeTranscript({ id: 'agent-2', ordinal: 2, display_name: 'Agent 2', status: 'processing' }),
    ]

    render(
      <SurfaceActivityProvider active>
        <AgentListDropdown
          transcripts={transcripts}
          selectedTranscriptId="agent-1"
          onSelect={vi.fn()}
          onCloseAgent={onCloseAgent}
        />
      </SurfaceActivityProvider>,
    )

    await user.hover(screen.getByRole('button', { name: 'All agents' }))
    expect(screen.getByRole('button', { name: 'Close Agent 2 from list' })).toBeDisabled()

    await user.click(screen.getByRole('button', { name: 'Close Agent 1 from list' }))
    expect(onCloseAgent).toHaveBeenCalledWith('agent-1')

    await user.keyboard('{Escape}')
    expect(screen.queryByRole('menu', { name: 'Session agents' })).not.toBeInTheDocument()
  })

  it('hides close controls in read-only linked sessions', async () => {
    const user = userEvent.setup()
    render(
      <SurfaceActivityProvider active>
        <AgentListDropdown
          transcripts={[makeTranscript({ id: 'agent-1', ordinal: 1, display_name: 'Agent 1' })]}
          selectedTranscriptId="agent-1"
          readOnly
          onSelect={vi.fn()}
          onCloseAgent={vi.fn()}
        />
      </SurfaceActivityProvider>,
    )

    await user.hover(screen.getByRole('button', { name: 'All agents' }))
    expect(screen.queryByRole('button', { name: 'Close Agent 1 from list' })).not.toBeInTheDocument()
  })
})
