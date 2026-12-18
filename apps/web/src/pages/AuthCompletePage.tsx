import { safeReturnTo } from '@/utils/authReturnTo'
import { useEffect, useMemo, useState } from 'react'
import { useNavigate, useSearchParams } from 'react-router-dom'
import { useQueryClient } from '@tanstack/react-query'
import { XCircle } from 'lucide-react'

import { recoverAuth } from '@/stores/authSession'
import CenteredLoader from '@/components/ui/CenteredLoader'
import RecoveryLink from '@/components/ui/RecoveryLink'
import StateView from '@/components/ui/StateView'
import { ProductAuthLayout } from '@product/surfaces/auth'
import { getPostAuthInviteDestination } from '@/utils/inviteFlow'

export default function AuthCompletePage() {
  const [searchParams] = useSearchParams()
  const navigate = useNavigate()
  const queryClient = useQueryClient()
  const [failed, setFailed] = useState(false)
  const inviteToken = searchParams.get('invite') ?? ''
  const returnTo = useMemo(() => safeReturnTo(searchParams.get('return_to')), [searchParams])

  useEffect(() => {
    let cancelled = false
    async function complete() {
      const recovery = await recoverAuth().catch(() => null)
      if (cancelled) return
      if (recovery?.kind !== 'ready') {
        setFailed(true)
        return
      }
      if (inviteToken) {
        navigate(await getPostAuthInviteDestination(inviteToken, queryClient), { replace: true })
        return
      }
      navigate(returnTo, { replace: true })
    }
    void complete()
    return () => {
      cancelled = true
    }
  }, [inviteToken, navigate, queryClient, returnTo])

  return (
    <ProductAuthLayout>
      {failed ? (
        <StateView
          icon={XCircle}
          tone="error"
          titleLevel={1}
          title="Authentication failed"
          description="Sign-in could not be completed."
          action={<RecoveryLink to="/login">Sign in</RecoveryLink>}
          role="alert"
          className="px-0"
        />
      ) : (
        <CenteredLoader className="py-12" />
      )}
    </ProductAuthLayout>
  )
}
