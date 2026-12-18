import RetryButton from '@athena/frontend/RetryButton'
import LoadingSpinner from '@athena/frontend/LoadingSpinner'
import { useEffect, useMemo, useState } from 'react'
import { AlertCircle, Plus } from 'lucide-react'

import { formatApiErrorMessage } from '@/api/client'
import { useRepoBranches } from '@/api/hooks'
import { BranchPicker } from '@/components/git/BranchPicker'
import DialogSelect, { type DialogSelectOption } from '@/components/ui/DialogSelect'
import StandardDialog from '@/components/ui/StandardDialog'
import { hasActiveWorkspaceHost } from '@/utils/labPage'
import type { Workspace } from '@/types'

export interface SessionAttachmentDraft {
  workspaceId: string
  branchName: string
  createBranch: boolean
}

interface SessionAttachmentPickerDialogProps {
  labId: string
  open: boolean
  workspaces: Workspace[]
  workspacesLoading?: boolean
  labDefaultBranch: string
  existingSelections?: readonly SessionAttachmentDraft[]
  onClose: () => void
  onAdd: (attachment: SessionAttachmentDraft) => void | Promise<void>
}

export default function SessionAttachmentPickerDialog({
  labId,
  open,
  workspaces,
  workspacesLoading = false,
  labDefaultBranch,
  existingSelections = [],
  onClose,
  onAdd,
}: SessionAttachmentPickerDialogProps) {
  const [workspaceId, setWorkspaceId] = useState('')
  const [branchName, setBranchName] = useState('')
  const [createBranch, setCreateBranch] = useState(false)
  const [branchPickerOpen, setBranchPickerOpen] = useState(false)
  const [submitting, setSubmitting] = useState(false)
  const [submitError, setSubmitError] = useState<string | null>(null)
  const workspace = useMemo(
    () => workspaces.find((candidate) => candidate.id === workspaceId) ?? null,
    [workspaceId, workspaces],
  )
  const connected = workspace ? hasActiveWorkspaceHost(workspace) : false
  const branchesQuery = useRepoBranches(labId, workspace?.repo_id ?? '', open)
  const branches = branchesQuery.data?.branches ?? []
  const hasBranchSnapshot = branchesQuery.data !== undefined
  const branchFirstLoadPending = (
    !hasBranchSnapshot
    && (branchesQuery.isLoading || branchesQuery.isFetching)
  )
  const branchFirstLoadError = !hasBranchSnapshot && branchesQuery.error
  const preferredBranch = [workspace?.current_branch?.trim(), labDefaultBranch]
    .find((name) => branches.some((branch) => branch.name === name)) ?? ''
  const selectedBranch = branches.some((branch) => branch.name === branchName)
    ? branchName : preferredBranch
  const normalizedBranchName = selectedBranch.trim()
  const duplicatesExistingSelection = (
    !createBranch
    && !!workspace
    && !!normalizedBranchName
    && existingSelections.some((selection) => (
      !selection.createBranch
      && selection.workspaceId === workspace.id
      && selection.branchName.trim() === normalizedBranchName
    ))
  )
  const workspaceOptions = useMemo<DialogSelectOption[]>(
    () => workspaces.map((candidate) => ({
      value: candidate.id,
      label: candidate.name,
    })),
    [workspaces],
  )

  useEffect(() => {
    if (!open) return
    setWorkspaceId('')
    setBranchName('')
    setCreateBranch(false)
    setBranchPickerOpen(false)
    setSubmitting(false)
    setSubmitError(null)
  }, [open])

  const handleAdd = async () => {
    if (
      !workspace
      || !normalizedBranchName
      || !branches.some((branch) => branch.name === normalizedBranchName)
      || duplicatesExistingSelection
      || submitting
    ) {
      return
    }
    setSubmitting(true)
    setSubmitError(null)
    try {
      await onAdd({
        workspaceId: workspace.id,
        branchName: normalizedBranchName,
        createBranch,
      })
      onClose()
    } catch (error) {
      setSubmitError(formatApiErrorMessage(error, 'Failed to load branches.'))
    } finally {
      setSubmitting(false)
    }
  }

  return (
    <StandardDialog
      open={open}
      title="Add repository"
      icon={<Plus className="h-4 w-4" />}
      size="lg"
      onClose={onClose}
      footer={(
        <>
          <button type="button" onClick={onClose} className="btn-secondary btn-sm">
            Cancel
          </button>
          <button
            type="button"
            onClick={() => { void handleAdd() }}
            disabled={
              submitting
              || !workspace
              || !branches.some((branch) => branch.name === normalizedBranchName)
              || !normalizedBranchName
              || duplicatesExistingSelection
              || branchFirstLoadPending
            }
            className="btn-primary btn-sm"
            aria-busy={submitting}
          >
            {submitting
              ? <LoadingSpinner label="Adding repository" tone="current" decorative />
              : <Plus className="h-3.5 w-3.5" />}
            Add repository
          </button>
        </>
      )}
    >
      <label
        htmlFor="session-attachment-workspace"
        className="mb-2 block text-xs font-medium text-fg-muted"
      >
        Repository
      </label>
      <DialogSelect
        id="session-attachment-workspace"
        value={workspaceId || null}
        options={workspaceOptions}
        placeholder={workspacesLoading ? <LoadingSpinner label="Loading repositories" /> : 'Select a repository'}
        disabled={workspacesLoading || submitting}
        onChange={(nextWorkspaceId) => {
          setSubmitError(null)
          setBranchPickerOpen(false)
          setWorkspaceId(nextWorkspaceId)
          setCreateBranch(false)
          setBranchName('')
        }}
        renderOption={(option) => {
          const candidate = workspaces.find((item) => item.id === option.value)
          const offline = candidate ? !hasActiveWorkspaceHost(candidate) : false
          return (
            <span className="min-w-0">
              <span className="block truncate font-mono text-xs text-fg">
                {candidate?.name ?? option.label}
              </span>
              <span className="mt-0.5 block truncate font-mono text-[10px] text-fg-muted">
                {candidate?.repo_url}
                {offline ? ' · offline' : ''}
              </span>
            </span>
          )
        }}
        renderValue={(option) => {
          const candidate = workspaces.find((item) => item.id === option?.value)
          if (!candidate) {
            return <span className="text-fg-muted">Select a repository</span>
          }
          return (
            <span className="flex min-w-0 items-center gap-2">
              <span className="truncate font-mono text-xs text-fg">{candidate.name}</span>
              <span className="min-w-0 flex-1 truncate font-mono text-[10px] text-fg-muted">
                {candidate.repo_url}
              </span>
            </span>
          )
        }}
      />

      {workspace ? (
        <div className="mt-4">
          <div className="mb-2 text-xs font-medium text-fg-muted">Source branch</div>
          <BranchPicker
            workspaceName={workspace.name}
            selectedBranch={selectedBranch}
            branches={branches}
            onRetry={() => branchesQuery.refetch()}
            placeholder="Select a branch"
            emptyMessage="No available branches"
            isLoading={branchFirstLoadPending}
            disabled={submitting}
            isOpen={branchPickerOpen}
            onDismiss={() => setBranchPickerOpen(false)}
            triggerAriaLabel={`Branch for ${workspace.name}`}
            listboxLabel={`Available branches for ${workspace.name}`}
            onToggle={() => {
              const next = !branchPickerOpen
              setBranchPickerOpen(next)
              if (next) void branchesQuery.refetch()
            }}
            onSelect={(selected) => {
              setSubmitError(null)
              setBranchName(selected)
              setBranchPickerOpen(false)
            }}
          />
          {branchFirstLoadPending ? (
            <div className="flex items-center gap-2 py-2 text-xs text-athena-200">
              <LoadingSpinner label="Loading branches" />
            </div>
          ) : branchFirstLoadError ? (
            <div className="mt-2 flex items-center gap-2 rounded-lg border border-line px-3 py-2 text-xs text-fg-muted">
              <AlertCircle className="h-3.5 w-3.5 shrink-0" />
              <span className="min-w-0 flex-1">Unable to load branches.</span>
              <RetryButton
                type="button"
                onClick={() => branchesQuery.refetch()}
                className="shrink-0 text-sm"
              >

                Retry
              </RetryButton>
            </div>
          ) : null}
          {duplicatesExistingSelection ? (
            <p className="mt-2 text-xs text-error">
              {selectedBranch} is already attached to this session. Choose another branch or create a new one.
            </p>
          ) : !connected ? (
            <p className="mt-2 text-xs text-fg-muted">
              The checkout will remain pending until eligible compute connects.
            </p>
          ) : null}
        </div>
      ) : null}

      <label className="mt-4 flex items-center gap-2 text-sm text-fg">
        <input
          type="checkbox"
          checked={createBranch}
          onChange={(event) => {
            setSubmitError(null)
            setCreateBranch(event.target.checked)
          }}
          disabled={submitting}
          className="dialog-checkbox"
        />
        <span>
          Create a new branch
          {selectedBranch ? ` from ${selectedBranch}` : ''}
        </span>
      </label>

      {submitError ? (
        <div className="mt-4 rounded-lg border border-error/30 bg-error/10 px-3 py-2 text-sm text-error">
          {submitError}
        </div>
      ) : null}
    </StandardDialog>
  )
}
