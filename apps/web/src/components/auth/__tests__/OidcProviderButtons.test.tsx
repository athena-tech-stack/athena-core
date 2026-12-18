import { render, screen } from '@testing-library/react'
import { describe, expect, it } from 'vitest'

import OidcProviderButtons from '../OidcProviderButtons'

describe('OidcProviderButtons', () => {
  it('renders a visual Google mark without changing the button name', () => {
    render(
      <OidcProviderButtons
        mode="signin"
        returnTo="/auth/complete"
        providers={[
          {
            id: 'google',
            label: 'Google',
            type: 'oidc',
            start_url: '/auth/oidc/google/start',
          },
        ]}
      />,
    )

    const button = screen.getByRole('button', { name: 'Sign in with Google' })
    const icon = button.querySelector('svg[aria-hidden="true"]')

    expect(icon).toBeInTheDocument()
    expect(icon).toHaveClass('h-4', 'w-4')
  })

  it('keeps non-Google providers text-only', () => {
    render(
      <OidcProviderButtons
        mode="signup"
        returnTo="/auth/complete"
        providers={[
          {
            id: 'enterprise-sso',
            label: 'Enterprise SSO',
            type: 'oidc',
            start_url: '/auth/oidc/enterprise/start',
          },
        ]}
      />,
    )

    const button = screen.getByRole('button', { name: 'Sign up with Enterprise SSO' })

    expect(button.querySelector('svg')).not.toBeInTheDocument()
  })
})
