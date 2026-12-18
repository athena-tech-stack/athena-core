import LoadingSpinner from '@athena/frontend/LoadingSpinner'
import { ProductAuthLayout } from '@product/surfaces/auth'
import { useQueryClient } from '@tanstack/react-query'
import { useState } from 'react'
import { Link, useLocation, useNavigate, useSearchParams } from 'react-router-dom'
import { useAuthConfig, useLogin } from '@/api/hooks'
import AuthConfigPending from '@/components/auth/AuthConfigPending'
import OidcProviderButtons from '@/components/auth/OidcProviderButtons'
import { useAuthStore } from '@/stores/auth'
import { getPasswordAuthErrorMessage, getRedirectAuthErrorMessage } from '@/utils/authErrors'
import { safeReturnTo } from '@/utils/authReturnTo'
import { buildInviteAuthUrl, getPostAuthInviteDestination } from '@/utils/inviteFlow'

export default function LoginPage() {
  const navigate = useNavigate()
  const location = useLocation()
  const [searchParams] = useSearchParams()
  const queryClient = useQueryClient()
  const setToken = useAuthStore((state) => state.setToken)
  const login = useLogin()
  const authConfig = useAuthConfig()

  const [email, setEmail] = useState(() => location.state?.email ?? '')
  const [password, setPassword] = useState('')
  const [error, setError] = useState('')
  const inviteToken = searchParams.get('invite') ?? ''
  const returnTo = safeReturnTo(searchParams.get('return_to'))
  const authError = searchParams.get('auth_error') ?? ''
  const registerHref = inviteToken
    ? buildInviteAuthUrl('/register', inviteToken)
    : `/register?return_to=${encodeURIComponent(returnTo)}`
  const oidcReturnTo = inviteToken
    ? `/auth/complete?invite=${encodeURIComponent(inviteToken)}`
    : `/auth/complete?return_to=${encodeURIComponent(returnTo)}`

  const completeInviteFlow = async () => {
    if (!inviteToken) {
      navigate(returnTo)
      return
    }
    navigate(await getPostAuthInviteDestination(inviteToken, queryClient))
  }

  const justRegistered = location.state?.registered
  const passwordReset = location.state?.passwordReset
  const displayedError = error || (authError ? getRedirectAuthErrorMessage(authError) : '')
  const showRegisteredPasswordHint = justRegistered && error === 'Invalid email or password'

  const handleSubmit = async (e: React.FormEvent) => {
    e.preventDefault()
    setError('')

    try {
      const result = await login.mutateAsync({ email, password })
      setToken(result.access_token)
      await completeInviteFlow()
    } catch (err: unknown) {
      setError(getPasswordAuthErrorMessage(err))
    }
  }

  if (!authConfig.data) {
    return (
      <AuthConfigPending
        loading={authConfig.isLoading}
        onRetry={() => authConfig.refetch()}
      />
    )
  }

  const oidcProviders = authConfig.data.oidc_providers
  const localPasswordEnabled = authConfig.data.local_password_enabled
  const passwordResetEnabled = authConfig.data.password_reset_enabled
  const canRegister = localPasswordEnabled || oidcProviders.length > 0

  return (
    <ProductAuthLayout>
      <div className="mb-8">
        <h1 className="mb-2 font-semibold text-fg text-2xl">Sign in</h1>
        <p className="text-fg-muted text-sm">Welcome back. Enter your credentials to continue.</p>
        {inviteToken ? (
          <p className="mt-2 text-sm text-athena-300">
            Continue with the invited email to join your team.
          </p>
        ) : null}
      </div>

      {oidcProviders.length > 0 && (
        <>
          <OidcProviderButtons providers={oidcProviders} mode="signin" returnTo={oidcReturnTo} />

          {localPasswordEnabled ? (
            <div className="flex items-center gap-3 my-6">
              <div className="flex-1 border-t border-line" />
              <span className="text-fg-muted text-xs">or continue with email</span>
              <div className="flex-1 border-t border-line" />
            </div>
          ) : null}
        </>
      )}

      {justRegistered && (
        <div className="bg-success/10 border border-success/30 text-success px-4 py-3 rounded-lg text-sm mb-6">
          Account created successfully. Please sign in.
        </div>
      )}

      {passwordReset && (
        <div className="bg-success/10 border border-success/30 text-success px-4 py-3 rounded-lg text-sm mb-6">
          Password reset successfully. Please sign in.
        </div>
      )}

      {displayedError && (
        <div className="bg-error/10 border border-error/30 text-error px-4 py-3 rounded-lg text-sm mb-6">
          {displayedError}
        </div>
      )}

      {localPasswordEnabled ? (
        <form onSubmit={handleSubmit} className="space-y-4">
          <div>
            <label htmlFor="email" className="block text-sm text-fg-muted mb-2">
              Email
            </label>
            <input
              id="email"
              name="username"
              type="email"
              value={email}
              onChange={(e) => setEmail(e.target.value)}
              className="w-full bg-bg-secondary border border-line rounded-lg px-4 py-2.5 text-fg placeholder-fg-subtle focus:outline-none focus:border-athena-500 transition-colors"
              placeholder="you@example.com"
              required
              autoComplete="username"
              autoCapitalize="none"
              autoCorrect="off"
              spellCheck={false}
            />
          </div>

          <div>
            <div className="flex items-center justify-between mb-2">
              <label htmlFor="password" className="block text-sm text-fg-muted">
                Password
              </label>
              {passwordResetEnabled ? (
                <Link
                  to="/forgot-password"
                  className="text-xs text-athena-400 hover:text-athena-300 transition-colors"
                >
                  Forgot password?
                </Link>
              ) : null}
            </div>
            <input
              id="password"
              name="password"
              type="password"
              value={password}
              onChange={(e) => setPassword(e.target.value)}
              className="w-full bg-bg-secondary border border-line rounded-lg px-4 py-2.5 text-fg placeholder-fg-subtle focus:outline-none focus:border-athena-500 transition-colors"
              placeholder="Enter your password"
              required
              autoComplete="current-password"
            />
            {showRegisteredPasswordHint && (
              <p className="mt-2 text-xs text-fg-muted">
                If your browser autofilled a saved password, re-enter the password you just created.
              </p>
            )}
          </div>

          <button
            type="submit"
            disabled={login.isPending}
            className="btn-primary w-full mt-2"
            aria-busy={login.isPending}
          >
            {login.isPending ? (
              <span className="flex items-center justify-center gap-2">
                <LoadingSpinner label="Signing in" tone="current" decorative />
                Signing in...
              </span>
            ) : (
              'Sign in'
            )}
          </button>
        </form>
      ) : oidcProviders.length === 0 && !authConfig.isLoading ? (
        <div className="rounded-lg border border-line bg-bg-secondary px-4 py-3 text-sm text-fg-muted">
          No authentication methods are configured for this deployment.
        </div>
      ) : null}

      {canRegister || !inviteToken ? (
        <div className="mt-6 text-center">
          <span className="text-fg-muted text-sm">
            {inviteToken ? 'Need an account? ' : 'New to Athena? '}
          </span>
          <Link to={registerHref} className="text-athena-400 hover:text-athena-300 text-sm transition-colors">
            {inviteToken ? 'Create one from this invite' : 'Create an account'}
          </Link>
        </div>
      ) : null}
    </ProductAuthLayout>
  )
}
