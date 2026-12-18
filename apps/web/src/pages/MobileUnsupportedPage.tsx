import { Laptop, Smartphone } from 'lucide-react'
import { Navigate, useLocation } from 'react-router-dom'

import { useIsMobile } from '@/hooks/useIsMobile'
import { sanitizeInternalAppPath } from '@/utils/navigation'
import RecoveryLink from '@/components/ui/RecoveryLink'

export default function MobileUnsupportedPage() {
  const isMobile = useIsMobile()
  const location = useLocation()
  const params = new URLSearchParams(location.search)
  const next = sanitizeInternalAppPath(params.get('next'))

  if (!isMobile) {
    return <Navigate to={next} replace />
  }

  return (
    <div className="min-h-screen bg-bg-primary text-fg flex items-center justify-center px-6 py-12">
      <div className="w-full max-w-lg rounded-3xl border border-line bg-bg-secondary/90 backdrop-blur-xl p-8 shadow-elevated">
        <div className="inline-flex h-12 w-12 items-center justify-center rounded-2xl bg-athena-500/15 text-athena-400">
          <Smartphone className="h-6 w-6" />
        </div>

        <h1 className="mt-6 font-semibold text-2xl">Desktop browser required</h1>
        <p className="mt-3 text-sm text-fg-muted leading-6">
          The beta app is currently desktop-only. You are still signed in, but this
          workspace experience is not available on mobile yet.
        </p>

        <div className="mt-6 rounded-2xl border border-line bg-bg-tertiary/60 p-4">
          <div className="flex items-center gap-2 text-sm text-fg">
            <Laptop className="h-4 w-4 text-athena-400" />
            Continue on desktop
          </div>
          <p className="mt-2 text-xs text-fg-subtle">
            Open Athena on a laptop or desktop browser to continue here:
          </p>
          <code className="mt-3 block overflow-x-auto rounded-xl bg-black/20 px-3 py-2 text-xs text-athena-300">
            {next}
          </code>
        </div>

        <div className="mt-6 flex flex-wrap gap-3">
          <RecoveryLink to="/">Home</RecoveryLink>
        </div>
      </div>
    </div>
  )
}
