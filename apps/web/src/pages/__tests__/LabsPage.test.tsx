import { act, fireEvent, render, screen } from '@testing-library/react'
import { MemoryRouter } from 'react-router-dom'
import { beforeEach, describe, expect, it, vi } from 'vitest'

import LabsPage from '../LabsPage'

const mocks = vi.hoisted(() => ({
  user: { selected_team_id: 'team-1' } as { selected_team_id: string | null } | undefined,
  userIsError: false,
  refetchUser: vi.fn(),
  data: undefined as { labs: Array<Record<string, unknown>> } | undefined,
  isLoading: false,
  isError: false,
  refetch: vi.fn(),
  writeText: vi.fn(),
}))

vi.mock('@/api/hooks', () => ({
  useCurrentUser: () => ({
    data: mocks.user,
    isError: mocks.userIsError,
    refetch: mocks.refetchUser,
  }),
  useLabs: () => ({
    data: mocks.data,
    isLoading: mocks.isLoading,
    isError: mocks.isError,
    refetch: mocks.refetch,
  }),
}))

vi.mock('@/components/InlineCommandHint', () => ({
  InlineCommandHint: () => <div>Add another lab with athena sync</div>,
}))

function renderPage() {
  return render(<MemoryRouter><LabsPage /></MemoryRouter>)
}

describe('LabsPage', () => {
  beforeEach(() => {
    vi.useRealTimers()
    vi.clearAllMocks()
    mocks.user = { selected_team_id: 'team-1' }
    mocks.userIsError = false
    mocks.data = undefined
    mocks.isLoading = false
    mocks.isError = false
    Object.defineProperty(navigator, 'clipboard', {
      configurable: true,
      value: { writeText: mocks.writeText },
    })
  })

  it('shows deterministic loading placeholders', () => {
    mocks.isLoading = true
    const { container } = renderPage()
    expect(screen.getByRole('status', { name: 'Loading labs' })).toBeInTheDocument()
    expect(container.querySelectorAll('.animate-pulse')).toHaveLength(3)
  })

  it('waits for team scope instead of projecting an empty lab list', () => {
    mocks.user = undefined

    const { container } = renderPage()

    expect(screen.getByRole('status', { name: 'Loading labs' })).toBeInTheDocument()
    expect(screen.queryByText('Loading labs...')).not.toBeInTheDocument()
    expect(container.querySelectorAll('.animate-pulse')).toHaveLength(3)
    expect(screen.queryByText('No labs yet')).not.toBeInTheDocument()
    expect(screen.queryByText('Add another lab with athena sync')).not.toBeInTheDocument()
  })

  it('retries the failed account read that owns team scope', () => {
    mocks.user = undefined
    mocks.userIsError = true

    renderPage()

    expect(screen.getByText('Unable to load account.')).toBeInTheDocument()
    fireEvent.click(screen.getByRole('button', { name: 'Retry' }))
    expect(mocks.refetchUser).toHaveBeenCalledOnce()
    expect(mocks.refetch).not.toHaveBeenCalled()
  })

  it('retries a failed first read instead of projecting an empty lab list', () => {
    mocks.isError = true

    renderPage()

    expect(screen.getByText('Unable to load labs.')).toBeInTheDocument()
    expect(screen.queryByText('No labs yet')).not.toBeInTheDocument()
    fireEvent.click(screen.getByRole('button', { name: 'Retry' }))
    expect(mocks.refetch).toHaveBeenCalledOnce()
  })

  it('keeps cached labs visible when a refresh fails', () => {
    mocks.isError = true
    mocks.data = {
      labs: [{
        id: 'lab-1', name: 'Cached Lab', description: null, daemon_status: 'offline',
        created_at: '2026-08-25T00:00:00Z',
      }],
    }

    renderPage()

    expect(screen.getByRole('link', { name: /Cached Lab/ })).toBeInTheDocument()
    expect(screen.queryByText('Unable to load labs.')).not.toBeInTheDocument()
  })

  it('copies the sync command and restores the copy affordance', () => {
    vi.useFakeTimers()
    mocks.data = { labs: [] }
    const { container } = renderPage()
    const button = screen.getByTitle('Copy to clipboard')
    fireEvent.click(button)
    expect(mocks.writeText).toHaveBeenCalledWith('athena sync')
    expect(container.querySelector('.text-athena-400')).toBeInTheDocument()
    act(() => vi.advanceTimersByTime(2000))
    expect(button).toBeInTheDocument()
  })

  it('renders connected, reconnecting, and offline labs with compact descriptions', () => {
    mocks.data = {
      labs: [
        {
          id: 'lab-1', name: 'Connected', description: 'Ready', daemon_status: 'connected',
          created_at: '2026-08-25T00:00:00Z',
        },
        {
          id: 'lab-2', name: 'Reconnecting', description: '', daemon_status: 'reconnecting',
          created_at: '2026-08-24T00:00:00Z',
        },
        {
          id: 'lab-3', name: 'Offline', description: null, daemon_status: 'offline',
          created_at: '2026-08-23T00:00:00Z',
        },
      ],
    }
    renderPage()

    expect(screen.getByRole('link', { name: /Connected/ })).toHaveAttribute('href', '/app/labs/lab-1')
    expect(screen.getByTitle('Daemon connected')).toHaveClass('status-dot-connected')
    expect(screen.getByTitle('Daemon reconnecting')).toHaveClass('status-dot-reconnecting')
    expect(screen.getByTitle('Daemon offline')).toHaveClass('status-dot-offline')
    expect(screen.getByText('Ready')).toBeInTheDocument()
    expect(screen.getByText('Add another lab with athena sync')).toBeInTheDocument()
  })
})
