import { createRepoBranch } from '@/api/hooks/sessions'
import LoadingSpinner from '@athena/frontend/LoadingSpinner'
import RetryButton from '@athena/frontend/RetryButton'
import { useRef, useState } from 'react'
import {
  Monitor,
  Plus,
  Trash2,
} from 'lucide-react'

import { useAppendSessionAttachments, useDeleteSessionAttachment } from '@/api/hooks'
import StandardDialog from '@/components/ui/StandardDialog'
import type {
  SessionAttachmentSummary,
  Workspace,
} from '@/types'
import { workspaceHasConnectedDaemon } from '@/utils/workspaces'
import { syncCommand as buildSyncCommand } from '@/utils/cliCommand'
import { BranchDropdown } from './BranchDropdown'
import { ConnectionIndicator } from './ConnectionIndicator'
import { BranchSummary } from './git/BranchPicker'
import { HomePanelShell, HomePanelSkeleton } from './HomePanelShell'
import CollectionState from './ui/CollectionState'
import { InlineCommandHint } from './InlineCommandHint'
import { HomePanelAddTile, SessionAddTile } from './SessionAddTile'
import SessionAttachmentPickerDialog from './session/SessionAttachmentPickerDialog'
import CheckoutStatusIndicator from './session/CheckoutStatusIndicator'

interface WorkspacePanelProps {
  workspaces: Workspace[]
  labId: string
  labName: string
  labDefaultBranch?: string
  isLoading?: boolean
  loadError?: boolean
  onRetryLoad?: (() => void) | undefined
  attachmentsLoading?: boolean
  sessionId?: string | null
  sessionAttachments?: SessionAttachmentSummary[]
  canManageSessions?: boolean
  onCreateSession?: (() => void) | undefined
  onRetrySessionPreparation?: (() => void) | undefined
  sessionPreparationPending?: boolean
}

interface WorkspaceAttachmentGroup {
  workspaceId: string
  attachments: SessionAttachmentSummary[]
}

function groupAttachmentsByWorkspace(
  attachments: SessionAttachmentSummary[],
): WorkspaceAttachmentGroup[] {
  const groups = new Map<string, SessionAttachmentSummary[]>()
  for (const attachment of attachments) {
    const group = groups.get(attachment.workspace_id)
    if (group) {
      group.push(attachment)
    } else {
      groups.set(attachment.workspace_id, [attachment])
    }
  }
  return [...groups].map(([workspaceId, groupedAttachments]) => ({
    workspaceId,
    attachments: groupedAttachments,
  }))
}

function AttachmentPreviewTile({
  attachment,
  workspace,
}: {
  attachment: SessionAttachmentSummary
  workspace: Workspace | null
}) {
  const workspaceName = workspace?.name || workspace?.repo_url || 'Repository'
  return (
    <div className="rounded-lg border border-line bg-bg-secondary/50 p-3">
      <div className="truncate text-sm font-medium text-fg">{workspaceName}</div>
      {workspace?.repo_url ? (
        <div className="mt-1 truncate font-mono text-[11px] text-fg-muted">
          {workspace.repo_url}
        </div>
      ) : null}
      <div className="mt-3 flex min-w-0 items-center gap-1 text-xs text-fg-muted">
        <BranchSummary
          branchName={attachment.branch_name}
          commitSha={attachment.head_sha}
          isDirty={attachment.is_dirty}
        />
      </div>
    </div>
  )
}

function AttachmentTile({
  labId,
  sessionId,
  attachment,
  workspace,
  onDelete,
  deleting,
  canManageSessions,
}: {
  labId: string
  sessionId: string
  attachment: SessionAttachmentSummary
  workspace: Workspace | null
  onDelete?: (() => void) | undefined
  deleting: boolean
  canManageSessions: boolean
}) {
  const workspaceName = workspace?.name || workspace?.repo_url || 'Repository'

  return (
    <div
      data-testid={`session-attachment-${attachment.attachment_id}`}
      className="group relative rounded-md border border-athena-500/30 bg-[#171511] px-2.5 py-2 shadow-[0_0_0_1px_rgba(251,191,36,0.12)]"
    >
      {onDelete ? (
        <button
          type="button"
          onClick={onDelete}
          disabled={deleting}
          aria-label={`Remove ${workspaceName} attachment`}
          className="absolute right-1 top-1.5 rounded p-1 text-fg-muted opacity-0 transition hover:text-error focus:opacity-100 group-hover:opacity-100 disabled:pointer-events-none"
          aria-busy={deleting}
        >
          {deleting
            ? <LoadingSpinner label="Removing attachment" decorative />
            : <Trash2 className="h-3.5 w-3.5" />}
        </button>
      ) : null}
      <div className={`mb-1 flex h-4 items-center gap-1.5 ${
        onDelete ? 'pr-7' : ''
      }`}>
        <span className="text-[10px] uppercase tracking-wide text-fg-subtle">
          Session checkout
        </span>
        {attachment.checkout_unavailable ? (
          <CheckoutStatusIndicator
            label={attachment.checkout_status_label}
            message={attachment.preparation_failure
              ? `${attachment.checkout_status_label}. Last preparation failure: ${attachment.preparation_failure.message}`
              : attachment.checkout_status_label}
          />
        ) : null}
      </div>
      {workspace ? (
        <BranchDropdown
          labId={labId}
          sessionId={sessionId}
          canonicalRef={workspace.repo_id ?? ''}
          workspaceName={workspaceName}
          attachment={attachment}
          readOnly={!canManageSessions}
        />
      ) : (
        <div className="truncate font-mono text-xs text-athena-400">
          {attachment.branch_name}
        </div>
      )}
    </div>
  )
}

export function WorkspacePanel({
  workspaces,
  labId,
  labName,
  labDefaultBranch = 'main',
  isLoading,
  loadError = false,
  onRetryLoad,
  attachmentsLoading,
  sessionId = null,
  sessionAttachments = [],
  canManageSessions = false,
  onCreateSession,
  onRetrySessionPreparation,
  sessionPreparationPending = false,
}: WorkspacePanelProps) {
  const appendAttachments = useAppendSessionAttachments()
  const deleteAttachment = useDeleteSessionAttachment()
  const [attachmentPickerOpen, setAttachmentPickerOpen] = useState(false)
  const [deleteTarget, setDeleteTarget] = useState<SessionAttachmentSummary | null>(null)
  const [deleteError, setDeleteError] = useState<string | null>(null)
  const appendIdempotencyKeyRef = useRef<string | null>(null)
  const deleteOperationIdRef = useRef<string | null>(null)
  const syncCommand = buildSyncCommand({ labName }).command
  const workspaceById = new Map(workspaces.map((workspace) => [workspace.id, workspace]))
  const attachmentGroups = groupAttachmentsByWorkspace(sessionAttachments)
  const connectedDaemonCount = [...new Set(
    sessionAttachments.map((attachment) => attachment.workspace_id),
  )].reduce((total, workspaceId) => {
    const workspace = workspaceById.get(workspaceId)
    return total + (
      workspace && workspaceHasConnectedDaemon(workspace)
        ? workspace.connected_daemon_count
        : 0
    )
  }, 0)
  const hasUnavailableCheckout = sessionAttachments.some(
    (attachment) => attachment.checkout_unavailable,
  )
  const openAttachmentPicker = () => {
    appendIdempotencyKeyRef.current = crypto.randomUUID()
    setAttachmentPickerOpen(true)
  }

  if (isLoading || attachmentsLoading) {
    return <HomePanelSkeleton />
  }

  if (loadError) {
    return (
      <HomePanelShell title="Workspaces" icon={Monitor}>
        <CollectionState
          kind="error"
          title="Unable to load workspace state."
          onRetry={() => onRetryLoad?.()}
        />
      </HomePanelShell>
    )
  }

  return (
    <HomePanelShell
      title="Workspaces"
      icon={Monitor}
      titleEnd={
        sessionId && canManageSessions && sessionAttachments.length > 0 ? (
          <div className="flex items-center gap-1">
            <button
              type="button"
              onClick={openAttachmentPicker}
              className="inline-flex h-5 w-5 shrink-0 items-center justify-center rounded-sm text-fg-muted transition-colors hover:text-athena-300 focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-athena-500/60"
              aria-label="Add repository attachment"
              title="Add repository"
            >
              <Plus aria-hidden="true" className="h-3 w-3" />
            </button>
            {hasUnavailableCheckout && onRetrySessionPreparation ? (
              <RetryButton
                onClick={onRetrySessionPreparation}
                className="h-5 min-w-8 shrink-0 text-[13px]"
                aria-label="Retry session checkouts"
                title="Retry session checkouts"
                disabled={sessionPreparationPending}
                aria-busy={sessionPreparationPending}
              >
                {sessionPreparationPending
                  ? <LoadingSpinner label="Preparing session checkouts" size="xs" decorative />
                  : 'Retry'}
              </RetryButton>
            ) : null}
          </div>
        ) : null
      }
      headerEnd={<ConnectionIndicator count={connectedDaemonCount} />}
    >
      {sessionId ? (
        sessionAttachments.length > 0 ? (
          <div className="space-y-3">
            {attachmentGroups.map(({ workspaceId, attachments }) => {
              const workspace = workspaceById.get(workspaceId) ?? null
              const connected = workspace ? workspaceHasConnectedDaemon(workspace) : false
              const reconnecting = workspace?.status === 'reconnecting'
              const workspaceName = workspace?.name || workspace?.repo_url || 'Repository'
              const connectedCount = connected ? workspace?.connected_daemon_count ?? 0 : 0
              return (
                <div
                  key={workspaceId}
                  data-testid={`workspace-attachment-group-${workspaceId}`}
                  className="rounded-lg border border-line bg-bg-secondary/50 p-3"
                >
                  <div className="flex min-w-0 items-center gap-2">
                    <span
                      className={`h-2 w-2 shrink-0 rounded-full ${
                        connected ? 'bg-success' : reconnecting ? 'bg-warning' : 'bg-fg-subtle'
                      }`}
                    />
                    <span className="truncate font-mono text-[13px] tracking-tight text-fg">
                      {workspaceName}
                    </span>
                    {workspace?.repo_url ? (
                      <span className="min-w-0 flex-1 truncate font-mono text-xs text-fg-muted">
                        {workspace.repo_url}
                      </span>
                    ) : null}
                    {workspace ? (
                      <div className="ml-auto shrink-0">
                        <ConnectionIndicator
                          count={connectedCount}
                          title={reconnecting ? 'Reconnecting' : undefined}
                        />
                      </div>
                    ) : null}
                  </div>
                  <div className={`mt-2 grid gap-2 ${
                    attachments.length > 1 ? 'sm:grid-cols-2' : ''
                  }`}>
                    {attachments.map((attachment) => (
                      <AttachmentTile
                        key={attachment.attachment_id}
                        labId={labId}
                        sessionId={sessionId}
                        attachment={attachment}
                        workspace={workspace}
                        canManageSessions={canManageSessions}
                        deleting={
                          deleteAttachment.isPending
                          && deleteTarget?.attachment_id === attachment.attachment_id
                        }
                        onDelete={
                          canManageSessions
                            ? () => {
                                setDeleteError(null)
                                deleteOperationIdRef.current = crypto.randomUUID()
                                setDeleteTarget(attachment)
                              }
                            : undefined
                        }
                      />
                    ))}
                  </div>
                </div>
              )
            })}
          </div>
        ) : (
          canManageSessions ? (
            <div className="grid gap-2 sm:grid-cols-2">
              <HomePanelAddTile label="Add repository" onClick={openAttachmentPicker} />
            </div>
          ) : (
            <div className="py-4 text-center text-sm text-fg-muted">
              No repositories are attached to this session.
            </div>
          )
        )
      ) : (
        <div className="grid gap-2 sm:grid-cols-2">
          {canManageSessions ? (
            <SessionAddTile onCreateSession={onCreateSession} />
          ) : null}
        </div>
      )}

      <InlineCommandHint
        label="Sync a daemon with"
        displayCommand={syncCommand}
        copyCommand={syncCommand}
        className="pt-4"
      />

      {sessionId && canManageSessions ? (
        <SessionAttachmentPickerDialog
          labId={labId}
          open={attachmentPickerOpen}
          workspaces={workspaces}
          workspacesLoading={isLoading}
          labDefaultBranch={labDefaultBranch}
          existingSelections={sessionAttachments.map((attachment) => ({
            workspaceId: attachment.workspace_id,
            branchName: attachment.branch_name,
            createBranch: false,
          }))}
          onClose={() => {
            setAttachmentPickerOpen(false)
            appendIdempotencyKeyRef.current = null
          }}
          onAdd={async (attachment) => {
            const idempotencyKey = appendIdempotencyKeyRef.current
            if (!idempotencyKey) return
            const canonicalRef = workspaceById.get(attachment.workspaceId)?.repo_url ?? ''
            const branch = attachment.createBranch ? await createRepoBranch(labId, {
              canonical_ref: canonicalRef,
              name: `session/${idempotencyKey}/0`,
              from_branch: attachment.branchName,
              idempotency_key: `${idempotencyKey}:branch:0`,
            }) : null
            await appendAttachments.mutateAsync({
              labId,
              sessionId,
              idempotencyKey,
              repos: [{
                canonicalRef,
                branchName: branch?.branch_name ?? attachment.branchName,
              }],
            })
          }}
        />
      ) : null}

      {canManageSessions ? (
        <StandardDialog
          open={deleteTarget !== null}
          title="Remove attachment?"
          description="The repository, branch, worktree, and runs remain unchanged."
          icon={<Trash2 className="h-4 w-4" />}
          tone="danger"
          size="lg"
          role="alertdialog"
          onClose={() => {
            if (deleteAttachment.isPending) return
            setDeleteTarget(null)
            setDeleteError(null)
            deleteOperationIdRef.current = null
          }}
          footer={(
            <>
              <button
                type="button"
                onClick={() => {
                  setDeleteTarget(null)
                  setDeleteError(null)
                  deleteOperationIdRef.current = null
                }}
                disabled={deleteAttachment.isPending}
                className="btn-ghost btn-sm"
              >
                Cancel
              </button>
              <button
                type="button"
                disabled={deleteAttachment.isPending || !deleteTarget || !sessionId}
                onClick={() => {
                  const operationId = deleteOperationIdRef.current
                  if (!deleteTarget || !sessionId || !operationId) return
                  setDeleteError(null)
                  void deleteAttachment.mutateAsync({
                    labId,
                    sessionId,
                    attachmentId: deleteTarget.attachment_id,
                    operationId,
                  }).then(() => {
                    setDeleteTarget(null)
                    deleteOperationIdRef.current = null
                  }).catch((error: unknown) => {
                    setDeleteError(
                      error instanceof Error ? error.message : 'Failed to remove attachment.',
                    )
                  })
                }}
                className="btn-danger btn-sm"
                aria-busy={deleteAttachment.isPending}
              >
                {deleteAttachment.isPending
                  ? <LoadingSpinner label="Removing attachment" tone="current" decorative />
                  : <Trash2 className="h-3.5 w-3.5" />}
                Remove
              </button>
            </>
          )}
        >
          {deleteTarget ? (
            <AttachmentPreviewTile
              attachment={deleteTarget}
              workspace={workspaceById.get(deleteTarget.workspace_id) ?? null}
            />
          ) : null}
          {deleteError ? (
            <div className="mt-3 rounded-lg border border-error/30 bg-error/10 px-3 py-2 text-sm text-error">
              {deleteError}
            </div>
          ) : null}
        </StandardDialog>
      ) : null}
    </HomePanelShell>
  )
}
