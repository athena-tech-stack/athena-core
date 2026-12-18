import { fireEvent, render, screen } from '@testing-library/react'
import { describe, expect, it, vi } from 'vitest'

import { EmptyRunsState } from '../EmptyRunsState'
import { RunsSection } from '../RunsSection'

describe('RunsSection', () => {
  it('renders the sans heading, body, and right-aligned header action', () => {
    render(
      <RunsSection
        title="Recent Runs"
        description="Latest workflow runs for this lab."
        headerAction={<button type="button">All runs</button>}
      >
        <div data-testid="section-body" />
      </RunsSection>,
    )

    const heading = screen.getByRole('heading', { name: 'Recent Runs' })
    expect(heading).not.toHaveClass('font-mono')
    expect(screen.getByText('Latest workflow runs for this lab.')).toBeInTheDocument()
    expect(screen.getByTestId('section-body')).toBeInTheDocument()
    expect(screen.getByRole('button', { name: 'All runs' })).toBeInTheDocument()
  })

  it('uses the aria-label override for composite titles', () => {
    render(
      <RunsSection
        title={<>Recent <span>Session</span> Runs</>}
        titleAriaLabel="Recent Session Runs"
      >
        <div />
      </RunsSection>,
    )

    expect(screen.getByRole('heading', { name: 'Recent Session Runs' })).toBeInTheDocument()
  })
})

describe('EmptyRunsState', () => {
  it('renders the bold title, muted description, and optional action', () => {
    const onAction = vi.fn()
    render(
      <EmptyRunsState
        title="No runs"
        description="Runs will appear here when you execute workflows."
        action={<button onClick={onAction}>Build a workflow</button>}
      />,
    )

    expect(screen.getByRole('heading', { name: 'No runs' })).toBeInTheDocument()
    expect(
      screen.getByText('Runs will appear here when you execute workflows.'),
    ).toBeInTheDocument()
    fireEvent.click(screen.getByRole('button', { name: 'Build a workflow' }))
    expect(onAction).toHaveBeenCalledTimes(1)
  })
})
