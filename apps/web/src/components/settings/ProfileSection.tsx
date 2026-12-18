import RetryButton from '@athena/frontend/RetryButton'
import { useCurrentUser } from '@/api/hooks'
import CenteredLoader from '@/components/ui/CenteredLoader'
import ProductProfilePlan from '@product/surfaces/profile'

export default function ProfileSection() {
  const userQuery = useCurrentUser()
  const { data: user } = userQuery
  const hasSnapshot = user !== undefined

  if (!hasSnapshot && !userQuery.isError) {
    return <CenteredLoader className="min-h-48" />
  }

  if (userQuery.isError && !hasSnapshot) {
    return (
      <div className="flex items-center gap-3 text-sm" role="alert">
        <span className="text-fg-muted">Profile is unavailable.</span>
        <RetryButton
          type="button"
          className="text-xs"
          onClick={() => userQuery.refetch()}
        >
          Retry
        </RetryButton>
      </div>
    )
  }

  return (
    <div className="space-y-6">
      <div className="space-y-4">
        <div>
          <label className="block text-sm text-fg-muted mb-1">Display Name</label>
          <div className="text-fg">{user?.display_name || '-'}</div>
        </div>
        <div>
          <label className="block text-sm text-fg-muted mb-1">Email</label>
          <div className="text-fg">{user?.email || '-'}</div>
        </div>
        <ProductProfilePlan />
      </div>
    </div>
  )
}
