import { apiFailure } from '@/api/client'

const DEV_AUTH_SERVER_UNREACHABLE_MESSAGE =
  'Athena server is unreachable. Start the API on port 8000 and try again.'
const PROD_AUTH_SERVER_UNREACHABLE_MESSAGE =
  'Unable to reach Athena right now. Please try again in a moment.'

function isNetworkFailure(error: unknown): boolean {
  if (!(error instanceof Error)) {
    return false
  }
  const message = error.message.toLowerCase()
  return (
    message.includes('failed to fetch')
    || message.includes('load failed')
    || message.includes('networkerror')
    || message.includes('network request failed')
  )
}

function getAuthServerUnreachableMessage(isDev = import.meta.env.DEV): string {
  return isDev
    ? DEV_AUTH_SERVER_UNREACHABLE_MESSAGE
    : PROD_AUTH_SERVER_UNREACHABLE_MESSAGE
}

export function getPasswordAuthErrorMessage(
  error: unknown,
  isDev = import.meta.env.DEV
): string {
  if (isNetworkFailure(error)) {
    return getAuthServerUnreachableMessage(isDev)
  }

  if (apiFailure(error)?.code === 'email_unverified') {
    return 'Email not verified. Please check your inbox for a verification link.'
  }

  return 'Invalid email or password'
}

export function getRedirectAuthErrorMessage(errorCode: string): string {
  if (errorCode === 'oidc_account_not_linked') {
    return 'This identity provider is not linked to that Athena account. Sign in another way first.'
  }

  return 'Authentication failed. Please try again.'
}
