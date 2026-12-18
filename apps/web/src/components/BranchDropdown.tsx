import { useState } from 'react'

import { formatApiErrorMessage } from '@/api/client'
import {
  useRepoBranches,
  useSelectSessionAttachmentBranch,
} from '@/api/hooks'
import { BranchPicker, BranchSummary } from '@/components/git/BranchPicker'
import type { SessionAttachmentSummary } from '@/types'

interface BranchDropdownProps {
  labId: string
  sessionId: string
  canonicalRef: string
  workspaceName: string
  attachment: SessionAttachmentSummary
  readOnly?: boolean
}

export function BranchDropdown({
  labId,
  sessionId,
  canonicalRef,
  workspaceName,
  attachment,
  readOnly = false,
}: BranchDropdownProps) {
  const [isOpen, setIsOpen] = useState(false)
  const [selectionError, setSelectionError] = useState<string | null>(null)
  const [pendingBranchName, setPendingBranchName] = useState<string | null>(null)
  const branchesQuery = useRepoBranches(labId, canonicalRef)
  const selectBranch = useSelectSessionAttachmentBranch()

  const handleToggle = () => {
    if (readOnly || selectBranch.isPending) return
    if (!isOpen) {
      void branchesQuery.refetch()
      setSelectionError(null)
      setIsOpen(true)
      return
    }
    setIsOpen(false)
    setSelectionError(null)
  }

  const handleSelectBranch = async (branchName: string) => {
    if (branchName === attachment.branch_name) {
      setIsOpen(false)
      setSelectionError(null)
      return
    }
    if (attachment.is_dirty) {
      setSelectionError('Commit or stash changes before switching branches.')
      return
    }

    setSelectionError(null)
    setPendingBranchName(branchName)
    try {
      await selectBranch.mutateAsync({
        labId,
        sessionId,
        attachmentId: attachment.attachment_id,
        branchName,
        expectedVersion: attachment.version,
      })
      setIsOpen(false)
    } catch (error) {
      setSelectionError(formatApiErrorMessage(error, 'Failed to load branches'))
    } finally {
      setPendingBranchName(null)
    }
  }

  const branches = branchesQuery.data?.branches ?? []
  const hasBranchSnapshot = branchesQuery.data !== undefined
  const branchLoadError = !hasBranchSnapshot && branchesQuery.error
    ? 'Unable to load branches.'
    : null
  const preparing = pendingBranchName !== null
  const statusLabel = attachment.state === 'dirty' || attachment.state === 'unpublished'
    ? attachment.checkout_status_label
    : null

  if (readOnly) {
    return (
      <div
        aria-label={`Branch for ${workspaceName}`}
        className="flex min-w-0 items-center gap-1 text-xs text-fg-muted"
      >
        <BranchSummary
          branchName={attachment.branch_name}
          commitSha={attachment.published_head_sha}
          isDirty={attachment.is_dirty}
          statusLabel={statusLabel}
        />
      </div>
    )
  }

  return (
    <div className="space-y-1">
      <BranchPicker
        workspaceName={workspaceName}
        selectedBranch={attachment.branch_name}
        branches={branches}
        emptyMessage="No available branches"
        isOpen={isOpen}
        onDismiss={() => { setIsOpen(false); setSelectionError(null) }}
        onToggle={handleToggle}
        onSelect={handleSelectBranch}
        currentBranch={attachment.branch_name}
        lastCommitSha={attachment.published_head_sha}
        isDirty={attachment.is_dirty}
        statusLabel={statusLabel}
        menuHorizontalBleed={11}
        menuOffset={13}
        triggerAriaLabel={`Switch branch for ${workspaceName}`}
        listboxLabel={`Available branches for ${workspaceName}`}
        isLoading={
          !hasBranchSnapshot
          && (branchesQuery.isLoading || branchesQuery.isFetching)
          && !branchLoadError
        }
        menuError={selectionError ?? branchLoadError}
        onRetry={
          selectionError
            ? undefined
            : () => { void branchesQuery.refetch() }
        }
        pendingBranchName={pendingBranchName}
        optionsDisabled={preparing}
      />
      {preparing ? (
        <div className="text-[10px] text-fg-muted">Preparing…</div>
      ) : null}
    </div>
  )
}
