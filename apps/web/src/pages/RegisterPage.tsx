import LoadingSpinner from '@athena/frontend/LoadingSpinner'
import { ProductAuthLayout } from '@product/surfaces/auth'
import { useState } from 'react'
import { Link, useNavigate, useSearchParams } from 'react-router-dom'
import { apiFailure } from '@/api/client'
import { useAuthConfig, useRegister, useRegisterFromInvite } from '@/api/hooks'
import AuthConfigPending from '@/components/auth/AuthConfigPending'
import OidcProviderButtons from '@/components/auth/OidcProviderButtons'
import { safeReturnTo } from '@/utils/authReturnTo'
import { buildInviteAuthUrl } from '@/utils/inviteFlow'

export default function RegisterPage() {
  const navigate = useNavigate()
  const [searchParams] = useSearchParams()
  const register = useRegister()
  const registerFromInvite = useRegisterFromInvite()
  const authConfig = useAuthConfig()

  const [email, setEmail] = useState('')
  const [password, setPassword] = useState('')
  const [confirmPassword, setConfirmPassword] = useState('')
  const [displayName, setDisplayName] = useState('')
  const [error, setError] = useState('')
  const inviteToken = searchParams.get('invite') ?? ''
  const returnTo = safeReturnTo(searchParams.get('return_to'))
  const loginHref = inviteToken
    ? buildInviteAuthUrl('/login', inviteToken)
    : `/login?return_to=${encodeURIComponent(returnTo)}`
  const oidcReturnTo = inviteToken
    ? `/auth/complete?invite=${encodeURIComponent(inviteToken)}`
    : `/auth/complete?return_to=${encodeURIComponent(returnTo)}`

  const handleSubmit = async (e: React.FormEvent) => {
    e.preventDefault()
    setError('')

    if (password !== confirmPassword) {
      setError('Passwords do not match')
      return
    }

    if (password.length < 8) {
      setError('Password must be at least 8 characters')
      return
    }

    try {
      if (inviteToken) {
        await registerFromInvite.mutateAsync({
          token: inviteToken,
          password,
          display_name: displayName.trim() || undefined,
        })
        navigate('/app/settings?tab=team&joined=true')
      } else {
        const createdUser = await register.mutateAsync({
          email,
          password,
          display_name: displayName.trim() || undefined,
          return_to: returnTo,
        })
        if (emailVerificationRequired && !createdUser.email_verified) {
          navigate(`/verify-email?return_to=${encodeURIComponent(returnTo)}`)
        } else {
          navigate(`/login?return_to=${encodeURIComponent(returnTo)}`, {
            state: { registered: true, email: email.trim() },
          })
        }
      }
    } catch (err: unknown) {
      const failureMessage = apiFailure(err)?.message
      if (failureMessage) {
        setError(failureMessage)
      } else if (err instanceof Error && err.message) {
        setError(err.message)
      } else {
        setError('Registration failed. Please try again.')
      }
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
  const emailVerificationRequired = authConfig.data.email_verification_required
  const registrationOpen = authConfig.data.registration_open
  const showPasswordRegistration = localPasswordEnabled

  return (
    <ProductAuthLayout>
      <div className="mb-8">
        <h1 className="font-semibold text-fg mb-2 text-2xl">
          {inviteToken ? 'Create your invited account' : 'Create an account'}
        </h1>
        <p className="text-fg-muted text-sm">
          {inviteToken
            ? 'Create an account to continue with this invitation.'
            : 'Get started with Athena in seconds.'}
        </p>
      </div>

      {!inviteToken && !registrationOpen && (
        <div className="bg-bg-secondary border border-line text-fg-muted px-4 py-3 rounded-lg text-sm mb-6">
          Signups are currently waitlist-only. Approved emails can register below, or{' '}
          <Link to="/waitlist" className="text-athena-400 hover:text-athena-300 transition-colors">
            join the waitlist
          </Link>
          .
        </div>
      )}

      {oidcProviders.length > 0 && (
        <>
          <OidcProviderButtons providers={oidcProviders} mode="signup" returnTo={oidcReturnTo} />

          {showPasswordRegistration ? (
            <div className="flex items-center gap-3 my-6">
              <div className="flex-1 border-t border-line" />
              <span className="text-fg-muted text-xs">or continue with email</span>
              <div className="flex-1 border-t border-line" />
            </div>
          ) : null}
        </>
      )}

      {error && (
        <div className="bg-error/10 border border-error/30 text-error px-4 py-3 rounded-lg text-sm mb-6">
          {error}
        </div>
      )}

      {showPasswordRegistration ? (
        <form onSubmit={handleSubmit} className="space-y-4">
          <div>
            <label htmlFor="displayName" className="block text-sm text-fg-muted mb-2">
              Name <span className="text-fg-subtle">(optional)</span>
            </label>
            <input
              id="displayName"
              name="name"
              type="text"
              value={displayName}
              onChange={(e) => setDisplayName(e.target.value)}
              className="w-full bg-bg-secondary border border-line rounded-lg px-4 py-2.5 text-fg placeholder-fg-subtle focus:outline-none focus:border-athena-500 transition-colors"
              placeholder="Your name"
              autoComplete="name"
            />
          </div>

          {!inviteToken ? (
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
          ) : null}

          <div>
            <label htmlFor="password" className="block text-sm text-fg-muted mb-2">
              Password
            </label>
            <input
              id="password"
              name="new-password"
              type="password"
              value={password}
              onChange={(e) => setPassword(e.target.value)}
              className="w-full bg-bg-secondary border border-line rounded-lg px-4 py-2.5 text-fg placeholder-fg-subtle focus:outline-none focus:border-athena-500 transition-colors"
              placeholder="At least 8 characters"
              required
              autoComplete="new-password"
            />
          </div>

          <div>
            <label htmlFor="confirmPassword" className="block text-sm text-fg-muted mb-2">
              Confirm Password
            </label>
            <input
              id="confirmPassword"
              name="confirmPassword"
              type="password"
              value={confirmPassword}
              onChange={(e) => setConfirmPassword(e.target.value)}
              className="w-full bg-bg-secondary border border-line rounded-lg px-4 py-2.5 text-fg placeholder-fg-subtle focus:outline-none focus:border-athena-500 transition-colors"
              placeholder="Confirm your password"
              required
              autoComplete="new-password"
            />
          </div>

          <button
            type="submit"
            disabled={register.isPending || registerFromInvite.isPending}
            className="btn-primary w-full mt-2"
            aria-busy={register.isPending || registerFromInvite.isPending}
          >
            {register.isPending || registerFromInvite.isPending ? (
              <span className="flex items-center justify-center gap-2">
                <LoadingSpinner label="Creating account" tone="current" decorative />
                Creating account...
              </span>
            ) : (
              'Create account'
            )}
          </button>
        </form>
      ) : oidcProviders.length === 0 && !authConfig.isLoading ? (
        <div className="rounded-lg border border-line bg-bg-secondary px-4 py-3 text-sm text-fg-muted">
          Account creation is not enabled for this deployment.
        </div>
      ) : null}

      <div className="mt-6 text-center">
        <span className="text-fg-muted text-sm">Already have an account? </span>
        <Link to={loginHref} className="text-athena-400 hover:text-athena-300 text-sm transition-colors">
          Sign in
        </Link>
      </div>
    </ProductAuthLayout>
  )
}
