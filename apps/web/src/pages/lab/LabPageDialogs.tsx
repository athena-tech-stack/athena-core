import LoadingSpinner from '@athena/frontend/LoadingSpinner'
import type { ReactNode } from 'react'

import { AlertTriangle } from 'lucide-react'

import StandardDialog from '@/components/ui/StandardDialog'
import type {
  RunPreparationStatus,
} from '@/hooks/labWorkflowRunStateSupport'

interface RunPreparationDialogProps {
  error: string | null
  status: RunPreparationStatus
  actionLabel: string
  busyLabel: string | null
  ready: boolean
  uploadCodeBundle: boolean
  onUploadCodeBundleChange: (checked: boolean) => void
  /** Optional run profile picker rendered above the workflow inputs. */
  runProfilePicker?: ReactNode
  /** Optional editable inputs and read-only outputs for the workflow interface. */
  workflowInterface?: ReactNode
  onCloseIdle: () => void
  onExited: () => void
  onCancel: () => void
  onPrepare: () => void
}

export function RunPreparationDialog({
  error,
  status,
  actionLabel,
  busyLabel,
  ready,
  uploadCodeBundle,
  onUploadCodeBundleChange,
  runProfilePicker,
  workflowInterface,
  onCloseIdle,
  onExited,
  onCancel,
  onPrepare,
}: RunPreparationDialogProps) {
  return (
    <StandardDialog
      open={status !== null}
      title="Prepare Run"
      description="Review the run requirements before starting the run."
      icon={<AlertTriangle className="h-4 w-4" />}
      tone="orange"
      size="xl"
      contentClassName="h-[56vh] min-h-[24rem]"
      onClose={onCloseIdle}
      onExited={onExited}
      footer={(
        <>
          <button
            onClick={onCancel}
            className="btn-ghost btn-sm"
            disabled={status !== 'idle'}
          >
            Cancel
          </button>
          <button
            onClick={onPrepare}
            className="btn-primary btn-sm min-w-[8rem] whitespace-nowrap"
            disabled={status !== 'idle' || !ready}
            aria-busy={status !== 'idle'}
          >
            {status !== 'idle' ? (
              <span className="flex items-center gap-2">
                <LoadingSpinner label="Preparing run" tone="current" decorative />
                {busyLabel}
              </span>
            ) : actionLabel}
          </button>
        </>
      )}
    >
      <div className="space-y-4">
        {error ? <p className="text-error text-sm">{error}</p> : null}
        {runProfilePicker ? (
          <div>
            <h4 className="mb-2 font-semibold uppercase tracking-wider text-fg-subtle text-base">
              Run profile
            </h4>
            {runProfilePicker}
          </div>
        ) : null}
        {workflowInterface}
        <label className="flex items-center gap-2 text-sm">
          <input
            type="checkbox"
            checked={uploadCodeBundle}
            disabled={status !== 'idle'}
            onChange={event => onUploadCodeBundleChange(event.currentTarget.checked)}
          />
          Upload a code bundle for this commit
        </label>
      </div>
    </StandardDialog>
  )
}
