import type { ReactNode } from 'react'
import { act, fireEvent, render, screen, waitFor } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { MemoryRouter, Route, Routes } from 'react-router-dom'
import { beforeEach, describe, expect, it, vi } from 'vitest'

import CLIAuthPage from '../CLIAuthPage'
import { ApiError } from '@/api/client'

const mockNavigate = vi.fn()
const mockLoginMutateAsync = vi.fn()
const mockApproveMutateAsync = vi.fn()
const mockDenyMutateAsync = vi.fn()
const mockSetToken = vi.fn()
let mockCurrentUserPending = false
let mockCurrentUser = {
  id: 'user-1',
  email: 'user@example.com',
  display_name: 'Test User',
  selected_team_id: 'team-1',
}

const mockAuthState = {
  token: null as string | null,
  setToken: mockSetToken,
}

vi.mock('@product/surfaces/auth', () => ({
  ProductAuthLayout: ({ children }: { children: ReactNode }) => <>{children}</>,
}))

vi.mock('@/stores/auth', () => ({
  useAuthStore: (selector: (state: typeof mockAuthState) => unknown) => selector(mockAuthState),
}))

vi.mock('@/api/hooks', () => ({
  useAuthConfig: () => ({
    data: {
      local_password_enabled: true,
      password_reset_enabled: true,
      email_verification_required: false,
      registration_open: true,
      oidc_providers: [],
    },
    isLoading: false,
  }),
  useLogin: () => ({
    mutateAsync: mockLoginMutateAsync,
    isPending: false,
  }),
  useApproveLoginSession: () => ({
    mutateAsync: mockApproveMutateAsync,
    isPending: false,
  }),
  useDenyLoginSession: () => ({
    mutateAsync: mockDenyMutateAsync,
    isPending: false,
  }),
  useCurrentUser: () => ({
    data: mockCurrentUserPending ? undefined : mockCurrentUser,
  }),
}))

vi.mock('react-router-dom', async () => {
  const actual = await vi.importActual<typeof import('react-router-dom')>('react-router-dom')
  return {
    ...actual,
    useNavigate: () => mockNavigate,
  }
})

function renderPage(initialEntry = '/auth/cli?session=session-1') {
  return render(
    <MemoryRouter initialEntries={[initialEntry]}>
      <Routes>
        <Route path="/auth/cli" element={<CLIAuthPage />} />
      </Routes>
    </MemoryRouter>,
  )
}

describe('CLIAuthPage', () => {
  beforeEach(() => {
    vi.useRealTimers()
    vi.clearAllMocks()
    mockAuthState.token = null
    mockCurrentUserPending = false
    mockLoginMutateAsync.mockReset()
    mockApproveMutateAsync.mockResolvedValue({})
    mockDenyMutateAsync.mockResolvedValue({})
    mockCurrentUser = {
      id: 'user-1',
      email: 'user@example.com',
      display_name: 'Test User',
      selected_team_id: 'team-1',
    }
  })

  it('denies the CLI session through the API and shows the denied state', async () => {
    const user = userEvent.setup()
    mockAuthState.token = 'token-1'

    renderPage()

    await user.click(screen.getByRole('button', { name: 'Cancel' }))

    await waitFor(() => {
      expect(mockDenyMutateAsync).toHaveBeenCalledWith('session-1')
    })
    expect(screen.getByRole('heading', { name: 'Request declined' })).toBeInTheDocument()
    expect(screen.getByText(/did not grant CLI access/)).toBeInTheDocument()
  })

  it('shows the verified-email guidance for unverified password logins', async () => {
    const user = userEvent.setup()
    mockLoginMutateAsync.mockRejectedValue(new ApiError(401, 'Unauthorized', {
      failure: {
        kind: 'unauthenticated',
        code: 'email_unverified',
        message: 'Email not verified. Please verify your email address.',
        retryable: false,
        certainty: 'known',
      },
    }))

    renderPage()

    await user.type(screen.getByLabelText('Email'), 'user@example.com')
    await user.type(screen.getByLabelText('Password'), 'password123')
    await user.click(screen.getByRole('button', { name: 'Continue' }))

    await waitFor(() => {
      expect(
        screen.getByText('Email not verified. Please check your inbox for a verification link.'),
      ).toBeInTheDocument()
    })
  })

  it('approves the account without team selection', async () => {
    const user = userEvent.setup()
    mockAuthState.token = 'token-1'
    renderPage()

    expect(screen.getByText('user@example.com')).toBeInTheDocument()
    expect(screen.queryByText('Active team')).not.toBeInTheDocument()
    await user.click(screen.getByRole('button', { name: 'Authorize CLI' }))
    expect(mockApproveMutateAsync).toHaveBeenCalledWith('session-1')
  })

  it('waits for the account before granting access', () => {
    mockAuthState.token = 'token-1'
    mockCurrentUserPending = true
    renderPage()

    expect(screen.getByRole('button', { name: 'Authorize CLI' })).toBeDisabled()
    expect(screen.getByRole('button', { name: 'Cancel' })).toBeEnabled()
    expect(mockApproveMutateAsync).not.toHaveBeenCalled()
  })

  it('does not submit an absent request and offers the canonical labs link', () => {
    renderPage('/auth/cli')
    expect(screen.getByRole('heading', { name: 'Invalid authorization request' })).toBeInTheDocument()
    expect(screen.getByRole('link', { name: 'Labs' })).toHaveAttribute('href', '/app/labs')
    expect(mockApproveMutateAsync).not.toHaveBeenCalled()
    expect(mockDenyMutateAsync).not.toHaveBeenCalled()
  })

  it('leaves successful authorization visible instead of redirecting away from the terminal task', async () => {
    vi.useFakeTimers()
    try {
      mockAuthState.token = 'token-1'
      renderPage()
      await act(async () => { fireEvent.click(screen.getByRole('button', { name: 'Authorize CLI' })) })
      await act(async () => { vi.advanceTimersByTime(3000) })
      expect(screen.getByRole('heading', { name: 'CLI authorized' })).toBeInTheDocument()
      expect(mockNavigate).not.toHaveBeenCalled()
    } finally {
      vi.useRealTimers()
    }
  })

  it.each([
    ['Authorize CLI', 'Could not confirm authorization'],
    ['Cancel', 'Could not confirm cancellation'],
  ])('reports an unconfirmed %s outcome without inventing expiry', async (action, heading) => {
    const user = userEvent.setup()
    mockAuthState.token = 'token-1'
    mockApproveMutateAsync.mockRejectedValueOnce(new Error('secret server detail'))
    mockDenyMutateAsync.mockRejectedValueOnce(new Error('secret server detail'))
    renderPage()
    await user.click(screen.getByRole('button', { name: action }))
    expect(await screen.findByRole('heading', { name: heading })).toBeInTheDocument()
    expect(screen.queryByText(/secret server detail|expired/)).not.toBeInTheDocument()
    expect(screen.getByText('Check your terminal for the result before trying again.')).toBeInTheDocument()
  })
})
