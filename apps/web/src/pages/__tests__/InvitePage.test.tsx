import type { ReactNode } from 'react'
import { beforeEach, describe, expect, it, vi } from 'vitest'
import { MemoryRouter, Route, Routes, useLocation } from 'react-router-dom'
import { render, screen, waitFor } from '@testing-library/react'
import userEvent from '@testing-library/user-event'

import InvitePage from '../InvitePage'

const mockAcceptInvite = vi.fn()
const mockLogout = vi.fn()
const mockNavigate = vi.fn()
const mockUseInviteStatus = vi.fn()

let mockAuthState = {
  token: null as string | null,
  logout: mockLogout,
}

let mockInviteStatusReturn: {
  data: unknown
  isLoading: boolean
  isError: boolean
  refetch: ReturnType<typeof vi.fn>
} = {
  data: undefined,
  isLoading: false,
  isError: false,
  refetch: vi.fn(),
}

vi.mock('@product/surfaces/auth', () => ({
  ProductAuthLayout: ({ children }: { children: ReactNode }) => <>{children}</>,
}))

vi.mock('@/stores/auth', () => ({
  useAuthStore: (selector: (state: typeof mockAuthState) => unknown) => selector(mockAuthState),
}))

vi.mock('@/api/hooks', () => ({
  useInviteStatus: (...args: unknown[]) => {
    mockUseInviteStatus(...args)
    return mockInviteStatusReturn
  },
  useAcceptInvite: () => ({
    mutateAsync: mockAcceptInvite,
    isPending: false,
  }),
}))

vi.mock('react-router-dom', async () => {
  const actual = await vi.importActual<typeof import('react-router-dom')>('react-router-dom')
  return {
    ...actual,
    useNavigate: () => mockNavigate,
  }
})

function LocationProbe() {
  const location = useLocation()
  return <div data-testid="location">{location.pathname}{location.search}</div>
}

function renderInvitePage(initialPath = '/invite/test-token') {
  return render(
    <MemoryRouter initialEntries={[initialPath]}>
      <Routes>
        <Route path="/invite/:token" element={<InvitePage />} />
        <Route path="/login" element={<LocationProbe />} />
      </Routes>
    </MemoryRouter>,
  )
}

describe('InvitePage', () => {
  beforeEach(() => {
    vi.clearAllMocks()
    mockAcceptInvite.mockReset()
    mockAcceptInvite.mockResolvedValue({})
    mockAuthState = {
      token: null,
      logout: mockLogout,
    }
    mockInviteStatusReturn = {
      data: undefined,
      isLoading: false,
      isError: false,
      refetch: vi.fn(),
    }
  })

  it('redirects visitors to invite-aware sign-in without revealing invite details', () => {
    mockInviteStatusReturn = {
      data: {
        state: 'ready',
        team_name: 'Test Team',
        role: 'member',
        expires_at: '2026-04-01T00:00:00Z',
      },
      isLoading: false,
      isError: false,
      refetch: vi.fn(),
    }

    renderInvitePage()

    expect(screen.getByTestId('location')).toHaveTextContent('/login?invite=test-token')
    expect(screen.queryByText('Test Team')).not.toBeInTheDocument()
    expect(screen.queryByText('invitee@example.com')).not.toBeInTheDocument()
    expect(mockUseInviteStatus).toHaveBeenCalledWith('test-token', null)
  })

  it('automatically accepts a matching invite', async () => {
    mockAuthState.token = 'auth-token'
    mockInviteStatusReturn = {
      data: {
        state: 'ready',
        team_name: 'Test Team',
        role: 'member',
        expires_at: '2026-04-01T00:00:00Z',
      },
      isLoading: false,
      isError: false,
      refetch: vi.fn(),
    }
    renderInvitePage()

    await waitFor(() => {
      expect(mockAcceptInvite).toHaveBeenCalledWith({ token: 'test-token' })
      expect(mockNavigate).toHaveBeenCalledWith(
        '/app/settings?tab=team&joined=true',
        { replace: true },
      )
    })
    expect(mockAcceptInvite).toHaveBeenCalledTimes(1)
    expect(screen.queryByText('Join Test Team')).not.toBeInTheDocument()
  })

  it('does not reveal target invite details to a mismatched account', async () => {
    mockAuthState.token = 'other-account-token'
    mockInviteStatusReturn = {
      data: { state: 'blocked_email_mismatch' },
      isLoading: false,
      isError: false,
      refetch: vi.fn(),
    }

    renderInvitePage()

    expect(screen.getByText('Use a different account')).toBeInTheDocument()
    expect(screen.queryByText('Test Team')).not.toBeInTheDocument()
    expect(screen.queryByText('invitee@example.com')).not.toBeInTheDocument()
    expect(screen.queryByText('Team invite')).not.toBeInTheDocument()
    expect(screen.getByRole('button', { name: 'Sign out and use another email' })).toBeInTheDocument()
    expect(mockAcceptInvite).not.toHaveBeenCalled()

    await userEvent.click(screen.getByRole('button', { name: 'Sign out and use another email' }))

    expect(mockLogout).toHaveBeenCalledOnce()
    expect(mockNavigate).toHaveBeenCalledWith('/login?invite=test-token', { replace: true })
  })

  it('automatically switches existing members into the invited team', async () => {
    mockAuthState.token = 'auth-token'
    mockInviteStatusReturn = {
      data: {
        state: 'already_member',
        team_name: 'Test Team',
      },
      isLoading: false,
      isError: false,
      refetch: vi.fn(),
    }
    renderInvitePage()

    await waitFor(() => {
      expect(mockAcceptInvite).toHaveBeenCalledWith({ token: 'test-token' })
      expect(mockNavigate).toHaveBeenCalledWith(
        '/app/settings?tab=team&joined=true',
        { replace: true },
      )
    })
    expect(screen.queryByText('Switch to Test Team')).not.toBeInTheDocument()
  })

  it('offers retry instead of treating a failed first read as an unavailable invite', async () => {
    const refetch = vi.fn()
    mockAuthState.token = 'auth-token'
    mockInviteStatusReturn = {
      data: undefined,
      isLoading: false,
      isError: true,
      refetch,
    }

    renderInvitePage()

    expect(screen.getByText('Could not load invitation')).toBeInTheDocument()
    expect(screen.queryByText('Invite unavailable')).not.toBeInTheDocument()

    await userEvent.click(screen.getByRole('button', { name: 'Retry' }))
    expect(refetch).toHaveBeenCalledOnce()
  })

  it('shows a spinner without loading copy during the first invite read', () => {
    mockAuthState.token = 'auth-token'
    mockInviteStatusReturn = {
      data: undefined,
      isLoading: true,
      isError: false,
      refetch: vi.fn(),
    }

    renderInvitePage()

    expect(screen.getByRole('status', { name: 'Loading' })).toBeInTheDocument()
    expect(screen.queryByText('Loading invitation...')).not.toBeInTheDocument()
  })

  it('keeps a cached invite authoritative when its refresh fails', async () => {
    mockAuthState.token = 'auth-token'
    mockInviteStatusReturn = {
      data: {
        state: 'ready',
        team_name: 'Cached Team',
        role: 'member',
        expires_at: '2026-04-01T00:00:00Z',
      },
      isLoading: false,
      isError: true,
      refetch: vi.fn(),
    }

    renderInvitePage()

    await waitFor(() => {
      expect(mockAcceptInvite).toHaveBeenCalledWith({ token: 'test-token' })
    })
    expect(screen.queryByText('Could not load invitation')).not.toBeInTheDocument()
  })

  it('shows an unavailable invite without revealing private details', () => {
    mockAuthState.token = 'auth-token'
    mockInviteStatusReturn = {
      data: { state: 'unavailable' },
      isLoading: false,
      isError: false,
      refetch: vi.fn(),
    }

    renderInvitePage()

    expect(screen.getByRole('heading', { name: 'Invite unavailable' })).toBeInTheDocument()
    expect(screen.getByText('This invitation has expired or is no longer available.')).toBeInTheDocument()
    expect(screen.queryByText('Team invite')).not.toBeInTheDocument()
    expect(mockAcceptInvite).not.toHaveBeenCalled()
  })

  it('offers retry when automatic acceptance fails', async () => {
    mockAuthState.token = 'auth-token'
    mockInviteStatusReturn = {
      data: {
        state: 'ready',
        team_name: 'Test Team',
        role: 'member',
        expires_at: '2026-04-01T00:00:00Z',
      },
      isLoading: false,
      isError: false,
      refetch: vi.fn(),
    }
    mockAcceptInvite.mockRejectedValueOnce(new Error('temporary failure'))

    renderInvitePage()

    expect(await screen.findByText('Could not accept invitation')).toBeInTheDocument()
    await userEvent.click(screen.getByRole('button', { name: 'Retry' }))

    await waitFor(() => {
      expect(mockAcceptInvite).toHaveBeenCalledTimes(2)
      expect(mockNavigate).toHaveBeenCalledWith(
        '/app/settings?tab=team&joined=true',
        { replace: true },
      )
    })
  })
})
