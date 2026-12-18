import { useState } from 'react'
import { Link, useSearchParams } from 'react-router-dom'
import { AlertCircle } from 'lucide-react'
import LoadingSpinner from '@athena/frontend/LoadingSpinner'
import { useApproveLoginSession, useAuthConfig, useCurrentUser, useDenyLoginSession, useLogin } from '@/api/hooks'
import OidcProviderButtons from '@/components/auth/OidcProviderButtons'
import CenteredLoader from '@/components/ui/CenteredLoader'
import CollectionState from '@/components/ui/CollectionState'
import StateView from '@/components/ui/StateView'
import { ProductAuthLayout } from '@product/surfaces/auth'
import { AuthorizationActions, AuthorizationDetail, AuthorizationRequest, AuthorizationResult, AuthorizationSummary, type AuthorizationDecision, type AuthorizationOutcome } from '@/core/auth/Authorization'
import { useAuthStore } from '@/stores/auth'
import { getPasswordAuthErrorMessage } from '@/utils/authErrors'

export default function CLIAuthPage() {
  const [params] = useSearchParams()
  const sessionId = params.get('session')
  return (
    <ProductAuthLayout>
      {sessionId ? <CLIRequest key={sessionId} sessionId={sessionId} /> : <AuthorizationResult outcome="invalid-request" />}
    </ProductAuthLayout>
  )
}

function CLIRequest({ sessionId }: { sessionId: string }) {
  const token = useAuthStore((state) => state.token)
  const setToken = useAuthStore((state) => state.setToken)
  const login = useLogin()
  const authConfig = useAuthConfig()
  const approveSession = useApproveLoginSession()
  const denySession = useDenyLoginSession()
  const userQuery = useCurrentUser()
  const [email, setEmail] = useState('')
  const [password, setPassword] = useState('')
  const [loginError, setLoginError] = useState('')
  const [outcome, setOutcome] = useState<AuthorizationOutcome | null>(null)
  const pending: AuthorizationDecision | null = approveSession.isPending ? 'approve' : denySession.isPending ? 'deny' : null
  const returnTo = `/auth/cli?session=${encodeURIComponent(sessionId)}`

  async function decide(decision: AuthorizationDecision) {
    if (pending) return
    try {
      if (decision === 'approve') {
        if (!userQuery.data) return
        await approveSession.mutateAsync(sessionId)
        setOutcome('approved')
      } else {
        await denySession.mutateAsync(sessionId)
        setOutcome('declined')
      }
    } catch {
      setOutcome(decision === 'approve' ? 'approve-failed' : 'deny-failed')
    }
  }

  async function signIn(event: React.FormEvent) {
    event.preventDefault()
    setLoginError('')
    try {
      const result = await login.mutateAsync({ email, password })
      setToken(result.access_token)
    } catch (error) {
      setLoginError(getPasswordAuthErrorMessage(error))
    }
  }

  if (outcome) return <AuthorizationResult outcome={outcome} />

  if (token) {
    return (
      <AuthorizationRequest
        kind="cli"
        title="Authorize CLI"
        description="Sign in to Athena from your terminal."
        actions={<AuthorizationActions onDecide={decide} pending={pending} disabled={!userQuery.data} approveLabel="Authorize CLI" />}
      >
        <AuthorizationSummary>
          <AuthorizationDetail label="Account">
            {userQuery.data ? userQuery.data.email : userQuery.isError ? 'Unavailable' : <LoadingSpinner label="Loading account" />}
          </AuthorizationDetail>
        </AuthorizationSummary>
        {!userQuery.data && userQuery.isError ? <StateView scope="inline" icon={AlertCircle} tone="error" title="Could not load account." role="alert" onRetry={() => userQuery.refetch()} className="mt-3" /> : null}
      </AuthorizationRequest>
    )
  }

  if (!authConfig.data) {
    return authConfig.isError
      ? <CollectionState kind="error" title="Unable to load sign-in options." onRetry={() => authConfig.refetch()} />
      : <CenteredLoader className="py-12" label="Loading sign-in options" />
  }
  const providers = authConfig.data.oidc_providers ?? []
  const localPasswordEnabled = authConfig.data.local_password_enabled ?? true
  const canRegister = localPasswordEnabled || providers.length > 0

  return (
    <AuthorizationRequest
      kind="cli"
      title="Sign in to continue"
      description="Sign in to Athena, then review the terminal request."
      footer={canRegister ? <>New to Athena? <Link to={`/register?return_to=${encodeURIComponent(returnTo)}`} className="text-athena-400 hover:text-athena-300">Create an account</Link></> : undefined}
    >
      {providers.length > 0 ? <>
        <OidcProviderButtons providers={providers} mode="signin" returnTo={`/auth/complete?return_to=${encodeURIComponent(returnTo)}`} />
        {localPasswordEnabled ? <div className="my-6 flex items-center gap-3"><div className="flex-1 border-t border-line" /><span className="text-xs text-fg-muted">or continue with email</span><div className="flex-1 border-t border-line" /></div> : null}
      </> : null}
      {loginError ? <div role="alert" className="mb-6 rounded-lg border border-error/30 bg-error/10 px-4 py-3 text-sm text-error">{loginError}</div> : null}
      {localPasswordEnabled ? (
        <form onSubmit={signIn} className="space-y-4">
          <div><label htmlFor="email" className="mb-2 block text-sm text-fg-muted">Email</label><input id="email" type="email" value={email} onChange={(event) => setEmail(event.target.value)} className="w-full rounded-lg border border-line bg-bg-secondary px-4 py-2.5 text-fg placeholder-fg-subtle focus:border-athena-500 focus:outline-none" placeholder="you@example.com" required autoComplete="email" /></div>
          <div><label htmlFor="password" className="mb-2 block text-sm text-fg-muted">Password</label><input id="password" type="password" value={password} onChange={(event) => setPassword(event.target.value)} className="w-full rounded-lg border border-line bg-bg-secondary px-4 py-2.5 text-fg placeholder-fg-subtle focus:border-athena-500 focus:outline-none" placeholder="Enter your password" required autoComplete="current-password" /></div>
          <button type="submit" disabled={login.isPending} aria-busy={login.isPending} aria-label="Continue" className="btn-primary mt-2 w-full">{login.isPending ? <LoadingSpinner label="Signing in" tone="current" /> : null}Continue</button>
        </form>
      ) : providers.length === 0 ? <div className="rounded-lg border border-line bg-bg-secondary px-4 py-3 text-sm text-fg-muted">No authentication methods are configured for this deployment.</div> : null}
    </AuthorizationRequest>
  )
}
