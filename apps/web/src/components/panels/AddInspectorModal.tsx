import LoadingSpinner from '@athena/frontend/LoadingSpinner'
import { useEffect, useId, useState } from 'react'
import { Eye, Check } from 'lucide-react'

import CenteredLoader from '@/components/ui/CenteredLoader'
import StandardDialog from '@/components/ui/StandardDialog'
import InspectorStatus from '@/components/inspectors/InspectorStatus'
import type { InspectorOption } from '@/utils/inspectorSource'

interface AddInspectorModalProps {
  open?: boolean
  inspectors?: InspectorOption[]
  loading?: boolean
  error?: unknown
  onClose: () => void
  onExited?: () => void
  onRetry?: () => void
  onSelect: (inspector: InspectorOption) => Promise<void> | void
  runCount?: number
}

export default function AddInspectorModal({
  open = true,
  inspectors,
  loading = false,
  error = null,
  onClose,
  onExited,
  onRetry,
  onSelect,
  runCount,
}: AddInspectorModalProps) {
  const formId = useId()
  const availableInspectors = inspectors ?? []
  const noAttachmentSource = !inspectors
  const [selectedInspectors, setSelectedInspectors] = useState<InspectorOption[]>([])
  const [submitting, setSubmitting] = useState(false)
  const [submitError, setSubmitError] = useState<string | null>(null)

  useEffect(() => {
    if (!open) return
    setSelectedInspectors([])
    setSubmitError(null)
  }, [open])

  const handleSubmit = async (e: React.FormEvent) => {
    e.preventDefault()
    if (submitting || selectedInspectors.length === 0) return

    setSubmitError(null)
    setSubmitting(true)
    try {
      for (const inspector of selectedInspectors) {
        await onSelect(inspector)
      }
      onClose()
    } catch (error) {
      setSubmitError(error instanceof Error ? error.message : 'Failed to add inspector.')
    } finally {
      setSubmitting(false)
    }
  }

  const canSubmit = selectedInspectors.length > 0

  return (
    <StandardDialog
      open={open}
      title="Add Inspector"
      description="Choose inspectors for the selected runs."
      icon={<Eye className="h-4 w-4" />}
      tone="purple"
      size="xl"
      contentClassName="h-[56vh] min-h-[24rem]"
      headerClassName="px-5 py-4 [&_[aria-hidden=true]]:h-7 [&_[aria-hidden=true]]:w-7 [&_p]:mt-1 [&_p]:truncate [&_p]:whitespace-nowrap"
      bodyClassName="flex min-h-0 flex-1 flex-col p-0 overflow-hidden"
      footerClassName="px-5 py-3"
      onClose={onClose}
      onExited={onExited}
      footer={(
        <>
          <button type="button" onClick={onClose} className="btn-secondary btn-sm">
            Cancel
          </button>
          <button
            type="submit"
            form={formId}
            disabled={submitting || !canSubmit}
            className="btn-primary btn-sm"
            aria-busy={submitting}
          >
            {submitting ? (
              <span className="flex items-center gap-2">
                <LoadingSpinner label="Adding inspectors" tone="current" decorative />
                Adding...
              </span>
            ) : (
              <>
                <Eye className="w-4 h-4" />
                {selectedInspectors.length > 1
                  ? `Add Inspectors (${selectedInspectors.length})`
                  : 'Add Inspector'}
              </>
            )}
          </button>
        </>
      )}
    >
      <form id={formId} onSubmit={handleSubmit} className="flex min-h-0 flex-1 flex-col">
        {submitError ? (
          <div role="alert" className="mx-2 mt-2 rounded border border-red-500/30 bg-red-500/10 px-3 py-2 text-xs text-red-400">
            {submitError}
          </div>
        ) : null}
        <div className="min-h-0 flex-1 overflow-auto p-2">
          {error ? (
            <InspectorStatus role="alert" message="Inspectors are unavailable" onRetry={onRetry} />
          ) : loading ? (
            <CenteredLoader className="h-full" label="Loading inspectors" />
          ) : noAttachmentSource ? (
            <InspectorStatus message="No attachment source selected" />
          ) : availableInspectors.length === 0 ? (
            <InspectorStatus message="No attachable inspectors found" />
          ) : (
            <div className="space-y-1">
              {availableInspectors.map((inspector) => {
                const isMultiRunContext = (runCount ?? 1) > 1
                const isDisabled = isMultiRunContext && inspector.multiRun === false
                const isSelected = selectedInspectors.some(
                  (selected) => selected.catalogKey === inspector.catalogKey,
                )

                return (
                  <button
                    key={inspector.catalogKey}
                    type="button"
                    onClick={() => !isDisabled && setSelectedInspectors((prev) =>
                      prev.some((selected) => selected.catalogKey === inspector.catalogKey)
                        ? prev.filter((selected) => selected.catalogKey !== inspector.catalogKey)
                        : [...prev, inspector]
                    )}
                    disabled={isDisabled}
                    aria-pressed={isSelected}
                    data-testid={`inspector-option-${inspector.catalogKey}`}
                    className={`w-full rounded-lg p-2 text-left transition-colors focus-visible:outline-none focus-visible:ring-1 focus-visible:ring-purple-400/60 ${
                      isDisabled
                        ? 'cursor-not-allowed opacity-50'
                        : isSelected
                          ? 'cursor-pointer bg-purple-500/10'
                          : 'cursor-pointer hover:bg-bg-tertiary'
                    }`}
                    title={isDisabled ? 'This inspector only works with a single run' : undefined}
                  >
                    <div className="flex items-start gap-2.5">
                      <div className="flex h-8 w-8 shrink-0 items-center justify-center rounded-md bg-purple-500/10">
                        <Eye className="w-4 h-4 text-purple-400" />
                      </div>
                      <div className="min-w-0 flex-1">
                        <div className="flex items-start justify-between gap-3">
                          <div className="flex min-w-0 flex-wrap items-center gap-x-2 gap-y-1">
                            <span className="text-sm font-medium text-fg">
                              {inspector.displayName || inspector.packageName}
                            </span>
                            {isDisabled ? (
                              <span className="text-[10px] text-fg-subtle">(single run only)</span>
                            ) : null}
                          </div>
                          {isSelected ? (
                            <Check className="h-4 w-4 shrink-0 text-athena-400" />
                          ) : null}
                        </div>
                        {inspector.sourceLabel ? (
                          <p className="mt-0.5 text-xs text-fg-muted">
                            {inspector.sourceLabel}
                          </p>
                        ) : null}
                        {inspector.description ? (
                          <p className="mt-0.5 text-xs leading-relaxed text-fg-subtle">
                            {inspector.description}
                          </p>
                        ) : null}
                      </div>
                    </div>
                  </button>
                )
              })}
            </div>
          )}
        </div>
      </form>
    </StandardDialog>
  )
}
