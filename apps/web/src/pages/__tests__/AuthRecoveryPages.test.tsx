import { fireEvent, render, screen, waitFor } from '@testing-library/react'
import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { MemoryRouter, Route, Routes } from 'react-router-dom'
import { beforeEach, describe, expect, it, vi } from 'vitest'

import AuthCompletePage from '../AuthCompletePage'
import ForgotPasswordPage from '../ForgotPasswordPage'
import ResetPasswordPage from '../ResetPasswordPage'
import VerifyEmailPage from '../VerifyEmailPage'

const mocks = vi.hoisted(() => ({
  forgot: { mutateAsync: vi.fn(), isPending: false },
  reset: { mutateAsync: vi.fn(), isPending: false },
  verify: { mutate: vi.fn(), isSuccess: false, isError: false, isPending: false },
  resend: { mutateAsync: vi.fn(), isPending: false },
  refresh: vi.fn(),
  inviteDestination: vi.fn(),
}))

vi.mock('@/api/hooks', () => ({
  useForgotPassword: () => mocks.forgot,
  useResetPassword: () => mocks.reset,
  useVerifyEmail: () => mocks.verify,
  useResendVerification: () => mocks.resend,
}))

vi.mock('@/stores/authSession', () => ({ recoverAuth: mocks.refresh }))
vi.mock('@/utils/inviteFlow', () => ({
  getPostAuthInviteDestination: mocks.inviteDestination,
}))
vi.mock('@product/surfaces/auth', () => ({
  ProductAuthLayout: ({ children }: { children: React.ReactNode }) => <main>{children}</main>,
}))

function renderAt(element: React.ReactNode, initialEntry: string) {
  const queryClient = new QueryClient({ defaultOptions: { queries: { retry: false } } })
  return render(
    <QueryClientProvider client={queryClient}>
      <MemoryRouter initialEntries={[initialEntry]}>
        <Routes>
          <Route path="*" element={element} />
          <Route path="/login" element={<div>Login destination</div>} />
          <Route path="/app/labs" element={<div>Labs destination</div>} />
          <Route path="/app/target" element={<div>Return destination</div>} />
          <Route path="/app/invite" element={<div>Invite destination</div>} />
        </Routes>
      </MemoryRouter>
    </QueryClientProvider>,
  )
}

describe('authentication recovery pages', () => {
  beforeEach(() => {
    vi.clearAllMocks()
    mocks.forgot.isPending = false
    mocks.forgot.mutateAsync.mockResolvedValue(undefined)
    mocks.reset.isPending = false
    mocks.reset.mutateAsync.mockResolvedValue(undefined)
    Object.assign(mocks.verify, { isSuccess: false, isError: false, isPending: false })
    mocks.resend.isPending = false
    mocks.resend.mutateAsync.mockResolvedValue(undefined)
    mocks.refresh.mockResolvedValue({kind: 'ready'})
    mocks.inviteDestination.mockResolvedValue('/app/invite')
  })

  it('keeps forgot-password responses anti-enumerating on success and failure', async () => {
    const view = renderAt(<ForgotPasswordPage />, '/forgot-password')
    fireEvent.change(screen.getByLabelText('Email'), { target: { value: 'user@example.com' } })
    fireEvent.click(screen.getByRole('button', { name: 'Send reset link' }))
    await screen.findByText(/If an account with that email exists/)
    expect(mocks.forgot.mutateAsync).toHaveBeenCalledWith({ email: 'user@example.com' })
    view.unmount()

    mocks.forgot.mutateAsync.mockRejectedValueOnce(new Error('not found'))
    renderAt(<ForgotPasswordPage />, '/forgot-password')
    fireEvent.change(screen.getByLabelText('Email'), { target: { value: 'missing@example.com' } })
    fireEvent.click(screen.getByRole('button', { name: 'Send reset link' }))
    expect(await screen.findByText(/If an account with that email exists/)).toBeInTheDocument()
  })

  it('validates reset tokens and passwords before navigating after success', async () => {
    const invalid = renderAt(<ResetPasswordPage />, '/reset-password')
    expect(screen.getByRole('heading', { name: 'Reset link unavailable' })).toBeInTheDocument()
    expect(screen.getByRole('link', { name: 'Request a reset link' })).toHaveAttribute('href', '/forgot-password')
    expect(screen.queryByLabelText('New password')).not.toBeInTheDocument()
    invalid.unmount()

    renderAt(<ResetPasswordPage />, '/reset-password?token=reset-token')
    const password = screen.getByLabelText('New password')
    const confirmation = screen.getByLabelText('Confirm password')
    fireEvent.change(password, { target: { value: 'short' } })
    fireEvent.change(confirmation, { target: { value: 'short' } })
    fireEvent.submit(screen.getByRole('button', { name: 'Reset password' }).closest('form')!)
    expect(screen.getByText('Password must be at least 8 characters.')).toBeInTheDocument()

    fireEvent.change(password, { target: { value: 'password-1' } })
    fireEvent.change(confirmation, { target: { value: 'password-2' } })
    fireEvent.submit(screen.getByRole('button', { name: 'Reset password' }).closest('form')!)
    expect(screen.getByText('Passwords do not match.')).toBeInTheDocument()

    fireEvent.change(confirmation, { target: { value: 'password-1' } })
    fireEvent.submit(screen.getByRole('button', { name: 'Reset password' }).closest('form')!)
    expect(await screen.findByText('Login destination')).toBeInTheDocument()
    expect(mocks.reset.mutateAsync).toHaveBeenCalledWith({
      token: 'reset-token',
      new_password: 'password-1',
    })
  })

  it('surfaces reset failure without leaving the form', async () => {
    mocks.reset.mutateAsync.mockRejectedValueOnce(new Error('expired'))
    renderAt(<ResetPasswordPage />, '/reset-password?token=reset-token')
    fireEvent.change(screen.getByLabelText('New password'), { target: { value: 'password-1' } })
    fireEvent.change(screen.getByLabelText('Confirm password'), { target: { value: 'password-1' } })
    fireEvent.submit(screen.getByRole('button', { name: 'Reset password' }).closest('form')!)
    expect(await screen.findByText('Failed to reset password. The link may have expired.')).toBeInTheDocument()
  })

  it('verifies token links and renders each authoritative mutation state', () => {
    const view = renderAt(<VerifyEmailPage />, '/verify-email?token=verify-token')
    expect(mocks.verify.mutate).toHaveBeenCalledWith({ token: 'verify-token' })
    view.unmount()

    mocks.verify.isPending = true
    const pending = renderAt(<VerifyEmailPage />, '/verify-email?token=verify-token')
    expect(screen.getByRole('status', { name: 'Loading' })).toBeInTheDocument()
    expect(screen.queryByText('Verifying your email...')).not.toBeInTheDocument()
    pending.unmount()

    Object.assign(mocks.verify, { isPending: false, isSuccess: true })
    const success = renderAt(<VerifyEmailPage />, '/verify-email?token=verify-token')
    expect(screen.getByRole('heading', { name: 'Email verified' })).toBeInTheDocument()
    success.unmount()

    Object.assign(mocks.verify, { isSuccess: false, isError: true })
    renderAt(<VerifyEmailPage />, '/verify-email?token=verify-token')
    expect(screen.getByRole('heading', { name: 'Verification failed' })).toBeInTheDocument()
  })

  it('resends verification with an anti-enumerating outcome', async () => {
    mocks.resend.mutateAsync.mockRejectedValueOnce(new Error('hidden'))
    renderAt(<VerifyEmailPage />, '/verify-email')
    fireEvent.change(screen.getByPlaceholderText('you@example.com'), {
      target: { value: 'user@example.com' },
    })
    fireEvent.click(screen.getByRole('button', { name: 'Resend verification email' }))
    expect(await screen.findByText(/we sent a new verification link/)).toBeInTheDocument()
    expect(mocks.resend.mutateAsync).toHaveBeenCalledWith({
      email: 'user@example.com',
      return_to: '/app/labs',
    })
  })

  it('preserves a safe return target across verification and resend', async () => {
    Object.assign(mocks.verify, { isSuccess: true })
    const view = renderAt(
      <VerifyEmailPage />,
      '/verify-email?token=verify-token&return_to=%2Fauth%2Fmcp%3Fclient_id%3Dclient-1',
    )
    expect(screen.getByRole('link', { name: 'Sign in' })).toHaveAttribute(
      'href',
      '/login?return_to=%2Fauth%2Fmcp%3Fclient_id%3Dclient-1',
    )
    view.unmount()

    Object.assign(mocks.verify, { isSuccess: false })
    renderAt(
      <VerifyEmailPage />,
      '/verify-email?return_to=%2Fauth%2Fmcp%3Fclient_id%3Dclient-1',
    )
    fireEvent.change(screen.getByPlaceholderText('you@example.com'), {
      target: { value: 'user@example.com' },
    })
    fireEvent.click(screen.getByRole('button', { name: 'Resend verification email' }))
    await waitFor(() => expect(mocks.resend.mutateAsync).toHaveBeenCalledWith({
      email: 'user@example.com',
      return_to: '/auth/mcp?client_id=client-1',
    }))
  })

  it('finishes auth at safe return, invite, default, and failure destinations', async () => {
    const returned = renderAt(<AuthCompletePage />, '/auth/complete?return_to=/app/target')
    expect(await screen.findByText('Return destination')).toBeInTheDocument()
    returned.unmount()

    const invited = renderAt(<AuthCompletePage />, '/auth/complete?invite=invite-token')
    expect(await screen.findByText('Invite destination')).toBeInTheDocument()
    expect(mocks.inviteDestination).toHaveBeenCalledWith('invite-token', expect.any(QueryClient))
    invited.unmount()

    const unsafe = renderAt(<AuthCompletePage />, '/auth/complete?return_to=//evil.example')
    expect(await screen.findByText('Labs destination')).toBeInTheDocument()
    unsafe.unmount()

    mocks.refresh.mockResolvedValueOnce({kind: 'rejected'})
    renderAt(<AuthCompletePage />, '/auth/complete')
    expect(await screen.findByRole('heading', { name: 'Authentication failed' })).toBeInTheDocument()
    expect(screen.getByRole('link', { name: 'Sign in' })).toHaveAttribute('href', '/login')
  })

  it('does not navigate after an in-flight completion unmounts', async () => {
    let resolveRefresh: ((value: {kind: string}) => void) | null = null
    mocks.refresh.mockReturnValueOnce(new Promise<{kind: string}>((resolve) => { resolveRefresh = resolve }))
    const view = renderAt(<AuthCompletePage />, '/auth/complete?return_to=/app/target')
    view.unmount()
    resolveRefresh?.({kind: 'ready'})
    await waitFor(() => expect(mocks.refresh).toHaveBeenCalledOnce())
  })
})
