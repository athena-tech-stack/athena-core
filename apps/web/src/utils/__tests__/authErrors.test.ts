import { describe, expect, it } from 'vitest'

import { ApiError } from '@/api/client'
import { getPasswordAuthErrorMessage, getRedirectAuthErrorMessage } from '@/utils/authErrors'

describe('authErrors', () => {
  it('detects unverified email via canonical failure code', () => {
    const error = new ApiError(401, 'Unauthorized', {
      failure: {
        kind: 'unauthenticated',
        code: 'email_unverified',
        message: 'Email not verified.',
        retryable: false,
        certainty: 'known',
      },
    })
    expect(getPasswordAuthErrorMessage(error, false)).toBe(
      'Email not verified. Please check your inbox for a verification link.'
    )
  })

  it('keeps the localhost API hint for password auth network failures in development', () => {
    expect(getPasswordAuthErrorMessage(new Error('Failed to fetch'), true)).toBe(
      'Athena server is unreachable. Start the API on port 8000 and try again.'
    )
  })

  it('uses the same production-safe message for password auth network failures', () => {
    expect(getPasswordAuthErrorMessage(new Error('Network request failed'), false)).toBe(
      'Unable to reach Athena right now. Please try again in a moment.'
    )
  })

  it('maps unlinked OIDC identities to actionable login copy', () => {
    expect(getRedirectAuthErrorMessage('oidc_account_not_linked')).toBe(
      'This identity provider is not linked to that Athena account. Sign in another way first.'
    )
  })

  it('keeps unknown redirect auth errors generic', () => {
    expect(getRedirectAuthErrorMessage('oidc_login_failed')).toBe(
      'Authentication failed. Please try again.'
    )
  })
})
