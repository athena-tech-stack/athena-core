import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { renderHook, waitFor } from '@testing-library/react'
import type { ReactNode } from 'react'
import { afterEach, describe, expect, it, vi } from 'vitest'

import { api } from '../client'
import {
  useActiveTeamId,
  useApproveLoginSession,
  useAuthConfig,
  useCurrentUser,
  useDenyLoginSession,
  useForgotPassword,
  useLogin,
  useRegister,
  useRegisterFromInvite,
  useResendVerification,
  useResetPassword,
  useVerifyEmail,
} from '../hooks/auth'
import { useAuthStore } from '@/stores/auth'
import type { User } from '@/types'

function user(selectedTeamId = 'team-1'): User {
  return {
    id: 'user-1',
    email: 'user@example.com',
    display_name: 'User',
    email_verified: true,
    selected_team_id: selectedTeamId,
    created_at: '2026-08-25T12:00:00Z',
  }
}

function harness() {
  const queryClient = new QueryClient({
    defaultOptions: {
      queries: { retry: false },
      mutations: { retry: false },
    },
  })
  const wrapper = ({ children }: { children: ReactNode }) => (
    <QueryClientProvider client={queryClient}>{children}</QueryClientProvider>
  )
  return { queryClient, wrapper }
}

describe('auth hooks', () => {
  afterEach(() => {
    vi.restoreAllMocks()
    useAuthStore.getState().setToken(null)
  })

  it('loads public auth configuration and scopes current-user lookup to a token', async () => {
    const withoutToken = harness()
    const get = vi.spyOn(api, 'get').mockResolvedValue({
      local_password_enabled: true,
      password_reset_enabled: true,
      email_verification_required: false,
      registration_open: true,
      oidc_providers: [],
      public_server_url: 'https://athena.example.test',
    })

    const config = renderHook(() => useAuthConfig(), { wrapper: withoutToken.wrapper })
    await waitFor(() => expect(config.result.current.isSuccess).toBe(true))
    const disabled = renderHook(() => useCurrentUser(), { wrapper: withoutToken.wrapper })
    await Promise.resolve()
    expect(disabled.result.current.fetchStatus).toBe('idle')
    expect(get).toHaveBeenCalledTimes(1)
    expect(get).toHaveBeenCalledWith('/auth/config')

    useAuthStore.getState().setToken('access-token')
    const withToken = harness()
    get.mockResolvedValue(user())
    const current = renderHook(() => useCurrentUser(), { wrapper: withToken.wrapper })
    await waitFor(() => expect(current.result.current.isSuccess).toBe(true))
    const activeTeam = renderHook(() => useActiveTeamId(), { wrapper: withToken.wrapper })
    await waitFor(() => expect(activeTeam.result.current).toBe('team-1'))
    expect(get).toHaveBeenLastCalledWith('/auth/me')
  })

  it('logs in with form encoding and registers normalized email addresses', async () => {
    const { queryClient, wrapper } = harness()
    const postForm = vi.spyOn(api, 'postForm').mockResolvedValue({ access_token: 'token' })
    const post = vi.spyOn(api, 'post').mockResolvedValue(user())
    const invalidate = vi.spyOn(queryClient, 'invalidateQueries')

    const login = renderHook(() => useLogin(), { wrapper })
    await login.result.current.mutateAsync({
      email: '  user@example.com  ',
      password: 'secret',
    })
    expect(postForm).toHaveBeenCalledWith('/auth/login', {
      username: 'user@example.com',
      password: 'secret',
    })
    expect(invalidate).toHaveBeenCalledWith({ queryKey: ['currentUser'] })

    const register = renderHook(() => useRegister(), { wrapper })
    await register.result.current.mutateAsync({
      email: '  new@example.com ',
      password: 'secret',
      display_name: 'New User',
    })
    expect(post).toHaveBeenCalledWith('/auth/register', {
      email: 'new@example.com',
      password: 'secret',
      display_name: 'New User',
    })
  })

  it('accepts an invitation, stores its access token, and refreshes current-user state', async () => {
    const { queryClient, wrapper } = harness()
    const post = vi.spyOn(api, 'post').mockResolvedValue({ access_token: 'invite-token' })
    const invalidate = vi.spyOn(queryClient, 'invalidateQueries')
    const invite = renderHook(() => useRegisterFromInvite(), { wrapper })

    await invite.result.current.mutateAsync({
      token: 'invite-1',
      password: 'secret',
      display_name: 'Invited User',
    })

    expect(post).toHaveBeenCalledWith('/auth/register-from-invite', {
      token: 'invite-1',
      password: 'secret',
      display_name: 'Invited User',
    })
    expect(useAuthStore.getState().token).toBe('invite-token')
    expect(invalidate).toHaveBeenCalledWith({ queryKey: ['currentUser'] })
  })

  it('routes password and verification operations without transforming their tokens', async () => {
    const { wrapper } = harness()
    const post = vi.spyOn(api, 'post').mockResolvedValue({ message: 'ok' })

    const forgot = renderHook(() => useForgotPassword(), { wrapper })
    await forgot.result.current.mutateAsync({ email: 'user@example.com' })
    const reset = renderHook(() => useResetPassword(), { wrapper })
    await reset.result.current.mutateAsync({ token: 'reset-1', new_password: 'new-secret' })
    const verify = renderHook(() => useVerifyEmail(), { wrapper })
    await verify.result.current.mutateAsync({ token: 'verify-1' })
    const resend = renderHook(() => useResendVerification(), { wrapper })
    await resend.result.current.mutateAsync({ email: 'user@example.com' })

    expect(post.mock.calls).toEqual([
      ['/auth/forgot-password', { email: 'user@example.com' }],
      ['/auth/reset-password', { token: 'reset-1', new_password: 'new-secret' }],
      ['/auth/verify-email', { token: 'verify-1' }],
      ['/auth/resend-verification', { email: 'user@example.com' }],
    ])
  })

  it('approves and denies login sessions through the dedicated client operations', async () => {
    const { queryClient, wrapper } = harness()
    const approveLoginSession = vi.spyOn(api, 'approveLoginSession').mockResolvedValue({
      status: 'approved',
    })
    const denyLoginSession = vi.spyOn(api, 'denyLoginSession').mockResolvedValue({
      status: 'denied',
    })
    const invalidate = vi.spyOn(queryClient, 'invalidateQueries')

    const approve = renderHook(() => useApproveLoginSession(), { wrapper })
    await approve.result.current.mutateAsync('login-1')
    expect(approveLoginSession).toHaveBeenCalledWith('login-1')
    expect(invalidate).not.toHaveBeenCalled()

    const deny = renderHook(() => useDenyLoginSession(), { wrapper })
    await deny.result.current.mutateAsync('login-2')
    expect(denyLoginSession).toHaveBeenCalledWith('login-2')
  })
})
