import { useState, type ReactNode } from 'react'
import { Navigate, Outlet, useLocation, useSearchParams } from 'react-router-dom'

import { useIsMobile } from '@/hooks/useIsMobile'
import { useAuthStore } from '@/stores/auth'
import { safeReturnTo } from '@/utils/authReturnTo'

interface GuardProps {
  children?: ReactNode
}

export function RequireAuth({ children }: GuardProps) {
  const location = useLocation()
  const token = useAuthStore((state) => state.token)

  if (!token) {
    return <Navigate to={`/login?return_to=${encodeURIComponent(location.pathname + location.search + location.hash)}`} replace />
  }

  return children ? <>{children}</> : <Outlet />
}

export function RedirectIfAuthenticated({ children }: GuardProps) {
  const [searchParams] = useSearchParams()
  const token = useAuthStore((state) => state.token)
  // Snapshot arrival state so an in-flight login or invite-registration submit
  // can finish its own post-auth navigation after setting the token.
  const [wasAuthenticatedOnMount] = useState(() => Boolean(token))

  if (wasAuthenticatedOnMount && token) {
    const inviteToken = searchParams.get('invite') ?? ''
    const destination = inviteToken
      ? `/invite/${encodeURIComponent(inviteToken)}`
      : safeReturnTo(searchParams.get('return_to'))
    return <Navigate to={destination} replace />
  }

  return children ? <>{children}</> : <Outlet />
}

export function DesktopAppGuard({ children }: GuardProps) {
  const isMobile = useIsMobile()
  const location = useLocation()

  if (isMobile) {
    const next = `${location.pathname}${location.search}${location.hash}`
    return <Navigate to={`/app/mobile-unsupported?next=${encodeURIComponent(next)}`} replace />
  }

  return children ? <>{children}</> : <Outlet />
}
