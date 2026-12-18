import type { ReactNode } from 'react'
import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { beforeEach, describe, expect, it, vi } from 'vitest'
import { MemoryRouter, Route, Routes } from 'react-router-dom'
import { render, screen } from '@testing-library/react'

import LoginPage from '@/pages/LoginPage'

const mockSetToken = vi.fn()

vi.mock('@product/surfaces/auth', () => ({
  ProductAuthLayout: ({ children }: { children: ReactNode }) => <>{children}</>,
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
    mutateAsync: vi.fn(),
    isPending: false,
  }),
}))

vi.mock('@/stores/auth', () => ({
  useAuthStore: (selector: (state: { setToken: typeof mockSetToken }) => unknown) =>
    selector({ setToken: mockSetToken }),
}))

describe('LoginPage', () => {
  beforeEach(() => {
    vi.clearAllMocks()
  })

  it('prefills the registered email from navigation state', () => {
    render(
      <QueryClientProvider client={new QueryClient()}>
        <MemoryRouter
          initialEntries={[
            {
              pathname: '/login',
              state: { registered: true, email: 'user@example.com' },
            },
          ]}
        >
          <Routes>
            <Route path="/login" element={<LoginPage />} />
          </Routes>
        </MemoryRouter>
      </QueryClientProvider>,
    )

    expect(screen.getByLabelText('Email')).toHaveValue('user@example.com')
    expect(screen.getByText('Account created successfully. Please sign in.')).toBeInTheDocument()
  })

  it('carries a safe return target into account creation', () => {
    render(
      <QueryClientProvider client={new QueryClient()}>
        <MemoryRouter initialEntries={['/login?return_to=%2Fauth%2Fmcp%3Fclient_id%3Dclient-1']}>
          <Routes>
            <Route path="/login" element={<LoginPage />} />
          </Routes>
        </MemoryRouter>
      </QueryClientProvider>,
    )

    expect(screen.getByRole('link', { name: 'Create an account' })).toHaveAttribute(
      'href',
      '/register?return_to=%2Fauth%2Fmcp%3Fclient_id%3Dclient-1',
    )
  })
})
