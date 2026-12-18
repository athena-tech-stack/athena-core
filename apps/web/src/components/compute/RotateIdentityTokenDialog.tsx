import { useEffect, useRef } from 'react'
import { KeyRound } from 'lucide-react'

import { useRotateComputeIdentityToken } from '@/api/hooks/compute'
import type { ComputeIdentity } from '@/types'
import StandardDialog from '../ui/StandardDialog'
import { OneTimeTokenBlock } from './OneTimeTokenBlock'
import { ComputeEnrollmentCommands } from './ComputeEnrollmentCommands'

interface RotateIdentityTokenDialogProps {
  labId: string
  identity: ComputeIdentity
  open: boolean
  onClose: () => void
}

/** Confirm-then-reveal dialog for a compute identity enrollment token. */
export function RotateIdentityTokenDialog({
  labId,
  identity,
  open,
  onClose,
}: RotateIdentityTokenDialogProps) {
  const rotateTokenMutation = useRotateComputeIdentityToken(labId)
  const rotatedToken = rotateTokenMutation.data?.token ?? null

  const resetRef = useRef(rotateTokenMutation.reset)
  resetRef.current = rotateTokenMutation.reset
  useEffect(() => () => resetRef.current(), [])

  return (
    <StandardDialog
      open={open}
      role="alertdialog"
      tone={rotatedToken ? 'success' : 'danger'}
      size={rotatedToken ? 'xl' : 'lg'}
      icon={<KeyRound className="h-4 w-4" />}
      title={rotatedToken ? 'New compute token' : 'Rotate compute token?'}
      description={rotatedToken ? undefined : (
        'The previous token will stop enrolling endpoints. Existing endpoint credentials continue to work.'
      )}
      onClose={onClose}
      onExited={() => rotateTokenMutation.reset()}
      footer={
        rotatedToken ? (
          <button type="button" className="btn-secondary btn-sm" onClick={onClose}>
            Done
          </button>
        ) : (
          <>
            <button type="button" className="btn-ghost btn-sm" onClick={onClose}>
              Cancel
            </button>
            <button
              type="button"
              className="btn-danger btn-sm"
              onClick={() => rotateTokenMutation.mutate(identity.id)}
              disabled={rotateTokenMutation.isPending}
            >
              {rotateTokenMutation.isPending ? 'Rotating…' : 'Rotate token'}
            </button>
          </>
        )
      }
    >
      {rotatedToken ? (
        <div className="space-y-3">
          <p className="text-sm text-fg-muted">
            Copy the new token now. It won&apos;t be shown again.
          </p>
          <OneTimeTokenBlock token={rotatedToken} />
          <p className="text-sm text-fg-muted">
            Enroll another endpoint with the new token:
          </p>
          <ComputeEnrollmentCommands
            computeToken={rotatedToken}
            daemonEnabled={identity.daemon_enabled}
            backends={identity.allowed_backends}
          />
        </div>
      ) : (
        <div className="space-y-2">
          <p className="truncate text-sm font-medium text-fg" title={identity.name}>
            {identity.name}
          </p>
          {rotateTokenMutation.isError && (
            <p className="text-xs text-error">Failed to rotate token. Try again.</p>
          )}
        </div>
      )}
    </StandardDialog>
  )
}
