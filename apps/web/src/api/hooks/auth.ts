import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query'

import { api } from '../client'
import { useAuthStore } from '@/stores/auth'
import type { User } from '@/types'

export interface AuthOIDCProvider {
  id: string
  label: string
  type: 'oidc'
  start_url: string
}

export interface AuthConfig {
  public_server_url: string
  local_password_enabled: boolean
  password_reset_enabled: boolean
  email_verification_required: boolean
  registration_open: boolean
  oidc_providers: AuthOIDCProvider[]
}

export function useAuthConfig() {
  return useQuery({
    queryKey: ['authConfig'],
    queryFn: () => api.get<AuthConfig>('/auth/config'),
    staleTime: 60_000,
  })
}

export function useCurrentUser() {
  const token = useAuthStore((state) => state.token)
  return useQuery({
    queryKey: ['currentUser'],
    queryFn: () => api.get<User>('/auth/me'),
    enabled: !!token, // Only fetch if we have a token
  })
}

export function useActiveTeamId() {
  const { data: user } = useCurrentUser()
  return user?.selected_team_id ?? ''
}

export function useLogin() {
  const queryClient = useQueryClient()
  return useMutation({
    mutationFn: (credentials: { email: string; password: string }) =>
      api.postForm<{ access_token: string }>('/auth/login', {
        username: credentials.email.trim(),
        password: credentials.password,
      }),
    onSuccess: () => {
      queryClient.invalidateQueries({ queryKey: ['currentUser'] })
    },
  })
}

export function useRegister() {
  return useMutation({
    mutationFn: (data: { email: string; password: string; display_name?: string; return_to?: string }) =>
      api.post<User>('/auth/register', {
        ...data,
        email: data.email.trim(),
      }),
  })
}

export function useRegisterFromInvite() {
  const queryClient = useQueryClient()
  const setToken = useAuthStore((state) => state.setToken)
  return useMutation({
    mutationFn: (data: { token: string; password: string; display_name?: string }) =>
      api.post<{ access_token: string }>('/auth/register-from-invite', data),
    onSuccess: (data) => {
      setToken(data.access_token)
      queryClient.invalidateQueries({ queryKey: ['currentUser'] })
    },
  })
}

export function useForgotPassword() {
  return useMutation({
    mutationFn: (data: { email: string }) =>
      api.post<{ message: string }>('/auth/forgot-password', data),
  })
}

export function useResetPassword() {
  return useMutation({
    mutationFn: (data: { token: string; new_password: string }) =>
      api.post<{ message: string }>('/auth/reset-password', data),
  })
}

export function useVerifyEmail() {
  return useMutation({
    mutationFn: (data: { token: string }) =>
      api.post<{ message: string }>('/auth/verify-email', data),
  })
}

export function useResendVerification() {
  return useMutation({
    mutationFn: (data: { email: string; return_to?: string }) =>
      api.post<{ message: string }>('/auth/resend-verification', data),
  })
}

export function useApproveLoginSession() {
  return useMutation({
    mutationFn: (sessionId: string) => api.approveLoginSession(sessionId),
  })
}

export function useDenyLoginSession() {
  return useMutation({
    mutationFn: (sessionId: string) => api.denyLoginSession(sessionId),
  })
}
