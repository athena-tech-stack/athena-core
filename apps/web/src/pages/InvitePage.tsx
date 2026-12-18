import { useCallback, useEffect, useRef, useState } from 'react'
import { Navigate, useNavigate, useParams } from 'react-router-dom'
import { AlertCircle, TriangleAlert, Users } from 'lucide-react'

import { useAcceptInvite, useInviteStatus } from '@/api/hooks'
import CenteredLoader from '@/components/ui/CenteredLoader'
import StateView from '@/components/ui/StateView'
import { ProductAuthLayout } from '@product/surfaces/auth'
import { useAuthStore } from '@/stores/auth'
import { buildInviteAuthUrl } from '@/utils/inviteFlow'

export default function InvitePage() {
  const navigate = useNavigate()
  const { token = '' } = useParams()
  const logout = useAuthStore((state) => state.logout)
  const authToken = useAuthStore((state) => state.token)
  const inviteStatus = useInviteStatus(token, authToken)
  const { mutateAsync: acceptInvite } = useAcceptInvite()

  const acceptingToken = useRef<string | null>(null)
  const [acceptFailed, setAcceptFailed] = useState(false)
  const invite = authToken ? inviteStatus.data : undefined

  const completeInvite = useCallback(async () => {
    if (!token || acceptingToken.current === token) return
    acceptingToken.current = token
    setAcceptFailed(false)
    try {
      await acceptInvite({ token })
      navigate('/app/settings?tab=team&joined=true', { replace: true })
    } catch {
      acceptingToken.current = null
      setAcceptFailed(true)
    }
  }, [acceptInvite, navigate, token])

  useEffect(() => {
    if (invite?.state === 'ready' || invite?.state === 'already_member') {
      void completeInvite()
    }
  }, [completeInvite, invite?.state])

  const handleSignOut = () => {
    logout()
    navigate(buildInviteAuthUrl('/login', token), { replace: true })
  }

  if (!token) return null
  if (!authToken) {
    return <Navigate to={buildInviteAuthUrl('/login', token)} replace />
  }

  let content
  if (inviteStatus.isLoading && invite === undefined) {
    content = <CenteredLoader className="py-12" />
  } else if (inviteStatus.isError && invite === undefined) {
    content = (
      <StateView
        icon={AlertCircle}
        titleLevel={1}
        title="Could not load invitation"
        description="Invitation details could not be loaded."
        onRetry={() => inviteStatus.refetch()}
        className="px-0"
      />
    )
  } else if (!invite || invite.state === 'unavailable') {
    content = (
      <StateView
        icon={TriangleAlert}
        tone="warning"
        titleLevel={1}
        title="Invite unavailable"
        description="This invitation has expired or is no longer available."
        role="alert"
        className="px-0"
      />
    )
  } else if (invite.state === 'blocked_email_mismatch') {
    content = (
      <StateView
        icon={Users}
        tone="warning"
        titleLevel={1}
        title="Use a different account"
        description="This invitation cannot be used with the account currently signed in."
        action={(
          <button type="button" onClick={handleSignOut} className="btn-secondary w-full">
            Sign out and use another email
          </button>
        )}
        role="alert"
        className="px-0"
      />
    )
  } else if (acceptFailed) {
    content = (
      <StateView
        icon={AlertCircle}
        tone="error"
        titleLevel={1}
        title="Could not accept invitation"
        description="Your membership could not be confirmed."
        onRetry={completeInvite}
        className="px-0"
      />
    )
  } else {
    content = <CenteredLoader className="py-12" />
  }

  return <ProductAuthLayout>{content}</ProductAuthLayout>
}
