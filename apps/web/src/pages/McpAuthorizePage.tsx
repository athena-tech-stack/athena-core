import { useState } from 'react'
import { Link, useLocation, useSearchParams } from 'react-router-dom'
import { useQuery } from '@tanstack/react-query'
import { AlertCircle } from 'lucide-react'
import LoadingSpinner from '@athena/frontend/LoadingSpinner'
import { api } from '@/api/client'
import { useCurrentUser } from '@/api/hooks'
import CenteredLoader from '@/components/ui/CenteredLoader'
import StateView from '@/components/ui/StateView'
import { AuthorizationActions, AuthorizationDetail, AuthorizationRequest, AuthorizationResult, AuthorizationSummary, type AuthorizationDecision } from '@/core/auth/Authorization'
import { useAuthStore } from '@/stores/auth'
import { ProductAuthLayout } from '@product/surfaces/auth'

type AuthorizationInfo = { client_name: string; redirect_uri: string; resource: string; scope: string }

export default function McpAuthorizePage() {
  const token = useAuthStore((state) => state.token)
  const location = useLocation()
  const [params] = useSearchParams()
  const [pending, setPending] = useState<AuthorizationDecision | null>(null)
  const [failedDecision, setFailedDecision] = useState<AuthorizationDecision | null>(null)
  const userQuery = useCurrentUser()
  const info = useQuery({
    queryKey: ['mcp-authorization', params.toString(), Boolean(token)],
    queryFn: () => api.get<AuthorizationInfo>(`/mcp/oauth/authorize?${params}`),
    enabled: Boolean(token),
    retry: false,
  })

  async function decide(decision: AuthorizationDecision) {
    if (pending || !info.data || (decision === 'approve' && !userQuery.data)) return
    setPending(decision)
    setFailedDecision(null)
    try {
      const result = await api.post<{ redirect_uri: string }>('/mcp/oauth/authorize', {
        request: Object.fromEntries(params), approve: decision === 'approve',
      })
      window.location.assign(result.redirect_uri)
    } catch {
      setFailedDecision(decision)
      setPending(null)
    }
  }

  return (
    <ProductAuthLayout>
      {!token ? (
        <AuthorizationRequest
          kind="mcp"
          title="Sign in to review access"
          description="Sign in to Athena to review this connection request."
          actions={<Link className="btn-primary w-full text-center" to={`/login?return_to=${encodeURIComponent(location.pathname + location.search)}`}>Sign in</Link>}
          footer="You will review the client and its access before authorizing."
        />
      ) : info.isPending ? (
        <CenteredLoader className="py-12" label="Verifying connection request" />
      ) : info.isError ? (
        <AuthorizationResult outcome="unverified-request" />
      ) : (
        <AuthorizationRequest
          kind="mcp"
          title={<>Authorize {info.data.client_name}</>}
          description="Connect this client to your Athena account."
          actions={<AuthorizationActions onDecide={decide} pending={pending} disabled={!userQuery.data} />}
          footer="Only authorize clients you trust. Revoke access anytime in Settings."
        >
          <AuthorizationSummary>
            <AuthorizationDetail label="Account">{userQuery.data ? userQuery.data.email : userQuery.isError ? 'Unavailable' : <LoadingSpinner label="Loading account" />}</AuthorizationDetail>
            <AuthorizationDetail label="Return to"><code className="break-all font-mono">{new URL(info.data.redirect_uri).origin}</code></AuthorizationDetail>
          </AuthorizationSummary>
          {!userQuery.data && userQuery.isError ? <StateView scope="inline" icon={AlertCircle} tone="error" title="Could not load account." role="alert" onRetry={() => userQuery.refetch()} className="mt-3" /> : null}
          <div className="mt-5 text-xs leading-5 text-fg-muted">
            <h2 className="mb-2 text-xs font-medium text-fg">Access</h2>
            <p>Can act with your Athena permissions across:</p>
            <ul className="my-2 list-disc space-y-1 pl-4"><li>Labs, repositories, runs, and models</li><li>Private Agents and connected endpoints</li></ul>
            <p className="mt-3">Runs and managed agents may incur charges.</p>
          </div>
          {failedDecision ? <StateView scope="inline" icon={AlertCircle} tone="error" role="alert" title={failedDecision === 'approve' ? 'Could not complete authorization.' : 'Could not complete cancellation.'} className="mt-4" /> : null}
        </AuthorizationRequest>
      )}
    </ProductAuthLayout>
  )
}
