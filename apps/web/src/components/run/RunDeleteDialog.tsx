import LoadingSpinner from '@athena/frontend/LoadingSpinner'
import { Trash2 } from 'lucide-react'

import StandardDialog from '@/components/ui/StandardDialog'
import type { Run } from '@/types'

interface RunSummaryItem {
  runId: string
  runNumber: number | null
  name: string | null
}

interface RunDeleteDialogProps {
  open: boolean
  selectedRunIds: string[]
  selectedRunSummaries: RunSummaryItem[]
  deleteBlockedRuns: Array<Pick<Run, 'id' | 'run_number' | 'name' | 'status'>>
  selectedRunsLoading: boolean
  deleteDialogError: string | null
  deleteRunPending: boolean
  bulkDeleteRunsPending: boolean
  onClose: () => void
  onConfirm: () => void
}

export default function RunDeleteDialog({
  open,
  selectedRunIds,
  selectedRunSummaries,
  deleteBlockedRuns,
  selectedRunsLoading,
  deleteDialogError,
  deleteRunPending,
  bulkDeleteRunsPending,
  onClose,
  onConfirm,
}: RunDeleteDialogProps) {
  const isSingleSelection = selectedRunIds.length === 1

  return (
    <StandardDialog
      open={open}
      title={isSingleSelection ? 'Delete Run' : 'Delete Runs'}
      description={
        isSingleSelection
          ? 'Permanently deletes this run and everything it produced.'
          : 'Permanently deletes the selected runs and everything they produced.'
      }
      icon={<Trash2 className="h-4 w-4" />}
      tone="danger"
      size="lg"
      role="alertdialog"
      onClose={onClose}
      footer={(
        <>
          <button
            type="button"
            onClick={onClose}
            className="btn-secondary btn-sm"
            disabled={deleteRunPending || bulkDeleteRunsPending}
          >
            Cancel
          </button>
          <button
            type="button"
            onClick={onConfirm}
            className="btn-danger btn-sm"
            disabled={
              selectedRunsLoading
              || deleteBlockedRuns.length > 0
              || deleteRunPending
              || bulkDeleteRunsPending
              || selectedRunIds.length === 0
            }
          >
            {isSingleSelection ? 'Delete run' : `Delete ${selectedRunIds.length} runs`}
          </button>
        </>
      )}
    >
      <div className="space-y-4">
        {selectedRunIds.length > 0 ? (
          <ul className="max-h-48 space-y-2 overflow-y-auto pr-1">
            {selectedRunSummaries.map((item) => (
              <li
                key={item.runId}
                title={item.runId}
                className="truncate text-sm text-fg"
              >
                {item.runNumber === null ? (
                  <LoadingSpinner label="Loading selected run" />
                ) : (
                  <>
                    <span className="text-fg-muted">#{item.runNumber} · </span>
                    <span className="font-medium">{item.name ?? 'Run'}</span>
                  </>
                )}
              </li>
            ))}
          </ul>
        ) : null}

        {deleteBlockedRuns.length > 0 ? (
          <div className="rounded-xl border border-error/30 bg-error/10 px-4 py-3 text-sm text-error">
            <p className="font-medium">
              Delete is only available for terminal runs.
            </p>
            <ul className="mt-2 space-y-1">
              {deleteBlockedRuns.map((candidate) => (
                <li key={candidate.id}>
                  #{candidate.run_number} · {candidate.name?.trim() || 'Run'} ({candidate.status})
                </li>
              ))}
            </ul>
          </div>
        ) : null}

        {deleteDialogError ? (
          <div className="rounded-xl border border-error/30 bg-error/10 px-4 py-3 text-sm text-error">
            {deleteDialogError}
          </div>
        ) : null}
      </div>
    </StandardDialog>
  )
}
