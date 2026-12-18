import ReadFailure from '@athena/frontend/ReadFailure'
import { ProductAuthLayout } from '@product/surfaces/auth'
import CenteredLoader from '@/components/ui/CenteredLoader'

interface AuthConfigPendingProps {
  loading: boolean
  onRetry: () => void
}

export default function AuthConfigPending({ loading, onRetry }: AuthConfigPendingProps) {
  return (
    <ProductAuthLayout>
      {loading ? (
        <CenteredLoader className="w-full py-12" />
      ) : (
        <ReadFailure
          align="center"
          gap={4}
          message="Authentication options are temporarily unavailable."
          onRetry={onRetry}
        />
      )}
    </ProductAuthLayout>
  )
}
