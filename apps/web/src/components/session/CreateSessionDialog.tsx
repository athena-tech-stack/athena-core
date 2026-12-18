import { limitTextCharacters } from '@/utils/text'
import { createRepoBranch } from '@/api/hooks/sessions'
import LoadingSpinner from '@athena/frontend/LoadingSpinner'
import { useEffect, useMemo, useRef, useState } from 'react'
import { AlertCircle, GitBranch, Plus, Trash2 } from 'lucide-react'

import { formatApiErrorMessage } from '@/api/client'
import { useCreateSession, useRepoBranches } from '@/api/hooks'
import { BranchPicker } from '@/components/git/BranchPicker'
import CenteredLoader from '@/components/ui/CenteredLoader'
import CollectionState from '@/components/ui/CollectionState'
import StandardDialog from '@/components/ui/StandardDialog'
import { hasActiveWorkspaceHost } from '@/utils/labPage'
import type { SessionAttachmentSummary, Workspace } from '@/types'
import SessionAttachmentPickerDialog, {
  type SessionAttachmentDraft,
} from './SessionAttachmentPickerDialog'

export type CreateSessionAttachmentSource =
  | { state: 'loading' }
  | { state: 'unavailable'; retry: () => void | Promise<unknown> }
  | { state: 'ready'; attachments: readonly SessionAttachmentSummary[] }

interface CreateSessionDialogProps {
  open?: boolean
  labId: string
  labDefaultBranch: string
  workspaces: Workspace[]
  workspacesLoading?: boolean
  attachmentSource: CreateSessionAttachmentSource
  onClose: () => void
  onExited?: () => void
  onCreated: (sessionId: string) => void
}

interface DraftAttachment extends SessionAttachmentDraft {
  draftId: string
}

interface FrozenSessionCreateRequest {
  labId: string
  idempotencyKey: string
  title: string | null
  repos: Array<{
    canonicalRef: string
    branchName: string
    createBranch: boolean
  }>
}

function DraftAttachmentRow({
  labId,
  draft,
  workspace,
  disabled,
  onChange,
  onRemove,
}: {
  labId: string
  draft: DraftAttachment
  workspace: Workspace | null
  disabled: boolean
  onChange: (next: DraftAttachment) => void
  onRemove: () => void
}) {
  const [pickerOpen, setPickerOpen] = useState(false)
  const connected = workspace ? hasActiveWorkspaceHost(workspace) : false
  const branchesQuery = useRepoBranches(labId, workspace?.repo_id ?? '', true)
  const branches = branchesQuery.data?.branches ?? []
  const hasBranchSnapshot = branchesQuery.data !== undefined
  const branchLoadError = !hasBranchSnapshot && branchesQuery.error

  const togglePicker = () => {
    if (disabled) return
    const next = !pickerOpen
    setPickerOpen(next)
    if (next) void branchesQuery.refetch()
  }

  return (
    <div className="group relative rounded-lg border border-line bg-bg-secondary/50 p-3">
      <button
        type="button"
        onClick={onRemove}
        disabled={disabled}
        aria-label={`Remove ${workspace?.name ?? 'repository'} attachment`}
        className="absolute right-1.5 top-1.5 rounded p-1 text-fg-muted opacity-0 transition hover:text-error focus:opacity-100 group-hover:opacity-100 disabled:pointer-events-none"
      >
        <Trash2 className="h-3.5 w-3.5" />
      </button>
      <div className="pr-8">
        <div className="truncate text-sm font-medium text-fg">
          {workspace?.name ?? 'Repository'}
        </div>
        {workspace?.repo_url ? (
          <div className="mt-1 truncate font-mono text-[11px] text-fg-muted">
            {workspace.repo_url}
          </div>
        ) : null}
      </div>

      <div className="mt-3">
        {workspace ? (
          <BranchPicker
            workspaceName={workspace.name}
            selectedBranch={draft.branchName}
            branches={branches}
            placeholder="Select a branch"
            emptyMessage="No available branches"
            disabled={disabled}
            isOpen={pickerOpen}
            onDismiss={() => setPickerOpen(false)}
            triggerAriaLabel={`Branch for ${workspace.name}`}
            listboxLabel={`Available branches for ${workspace.name}`}
            menuError={
              branchLoadError
                ? 'Unable to load branches.'
                : null
            }
            onRetry={
              () => branchesQuery.refetch()
            }
            onToggle={togglePicker}
            onSelect={(branchName) => {
              onChange({ ...draft, branchName })
              setPickerOpen(false)
            }}
          />
        ) : (
          <div className="font-mono text-xs text-athena-300">{draft.branchName}</div>
        )}
        {!hasBranchSnapshot && branchesQuery.isFetching ? (
          <div className="mt-2 flex items-center gap-1.5 text-xs text-fg-muted">
            <LoadingSpinner label="Loading branches" />
          </div>
        ) : null}
        {!connected ? (
          <p className="mt-2 text-xs text-fg-muted">
            The checkout will remain pending until eligible compute connects.
          </p>
        ) : null}
      </div>

      <label className="mt-3 flex items-center gap-2 text-xs text-fg">
        <input
          type="checkbox"
          checked={draft.createBranch}
          onChange={(event) => onChange({ ...draft, createBranch: event.target.checked })}
          disabled={disabled}
          className="dialog-checkbox"
        />
        <span>Create a new branch from {draft.branchName}</span>
      </label>
    </div>
  )
}

export default function CreateSessionDialog({
  open = true,
  labId,
  labDefaultBranch,
  workspaces,
  workspacesLoading = false,
  attachmentSource,
  onClose,
  onExited,
  onCreated,
}: CreateSessionDialogProps) {
  const createSessionMutation = useCreateSession()
  const [sessionName, setSessionName] = useState('')
  const [drafts, setDrafts] = useState<DraftAttachment[]>([])
  const [pickerOpen, setPickerOpen] = useState(false)
  const [createDialogError, setCreateDialogError] = useState<string | null>(null)
  const [submittedRequest, setSubmittedRequest] = useState<FrozenSessionCreateRequest | null>(null)
  const [attachmentsInitialized, setAttachmentsInitialized] = useState(false)
  const idempotencyKeyRef = useRef<string | null>(null)
  const wasOpenRef = useRef(false)
  const workspaceById = useMemo(
    () => new Map(workspaces.map((workspace) => [workspace.id, workspace])),
    [workspaces],
  )

  useEffect(() => {
    if (!open) {
      wasOpenRef.current = false
      setAttachmentsInitialized(false)
      return
    }
    if (!wasOpenRef.current) {
      wasOpenRef.current = true
      setAttachmentsInitialized(false)
      idempotencyKeyRef.current = crypto.randomUUID()
      setCreateDialogError(null)
      setSubmittedRequest(null)
      setSessionName('')
      setPickerOpen(false)
      setDrafts([])
    }
    if (attachmentSource.state !== 'ready' || attachmentsInitialized) return
    setDrafts(attachmentSource.attachments.map((attachment) => ({
      draftId: crypto.randomUUID(),
      workspaceId: attachment.workspace_id,
      branchName: attachment.branch_name,
      createBranch: false,
    })))
    setAttachmentsInitialized(true)
  }, [attachmentSource, attachmentsInitialized, open])

  const updateDraft = (draftId: string, next: DraftAttachment) => {
    setCreateDialogError(null)
    setDrafts((current) => current.map((draft) => (
      draft.draftId === draftId ? next : draft
    )))
  }

  const [submitting, setSubmitting] = useState(false)

  const handleConfirm = async () => {
    if (submitting) return
    if (attachmentSource.state !== 'ready' || !attachmentsInitialized) return
    const idempotencyKey = idempotencyKeyRef.current
    if (!idempotencyKey) return
    const request = submittedRequest ?? {
      labId,
      idempotencyKey,
      title: sessionName.trim() || null,
      repos: drafts.map((draft) => ({
        canonicalRef: workspaceById.get(draft.workspaceId)?.repo_url ?? '',
        branchName: draft.branchName,
        createBranch: draft.createBranch,
      })),
    }
    if (!submittedRequest) setSubmittedRequest(request)
    setCreateDialogError(null)
    setSubmitting(true)
    try {
      const repos = []
      for (const [index, repo] of request.repos.entries()) {
        const branch = repo.createBranch ? await createRepoBranch(request.labId, {
          canonical_ref: repo.canonicalRef,
          name: `session/${request.idempotencyKey}/${index}`,
          from_branch: repo.branchName,
          idempotency_key: `${request.idempotencyKey}:branch:${index}`,
        }) : null
        repos.push({ canonicalRef: repo.canonicalRef, branchName: branch?.branch_name ?? repo.branchName })
      }
      const created = await createSessionMutation.mutateAsync({ ...request, repos })
      onCreated(created.id)
    } catch (error) {
      setCreateDialogError(formatApiErrorMessage(error, 'Failed to create session.'))
    } finally {
      setSubmitting(false)
    }
  }

  const controlsDisabled = submitting || submittedRequest !== null
  const attachmentsReady = attachmentSource.state === 'ready' && attachmentsInitialized

  return (
    <>
      <StandardDialog
        open={open}
        title="New session"
        description="Start from the current session’s repositories, or compose a different set."
        icon={<GitBranch className="h-4 w-4" />}
        size="xl"
        titleId="session-create-title"
        onClose={onClose}
        onExited={onExited}
        footer={(
          <>
            <button type="button" onClick={onClose} className="btn-secondary btn-sm">
              Cancel
            </button>
            <button
              type="button"
              onClick={() => { void handleConfirm() }}
              disabled={submitting || workspacesLoading || !attachmentsReady}
              className="btn-primary btn-sm"
              aria-busy={submitting}
            >
              {submitting
                ? <LoadingSpinner label="Creating session" tone="current" decorative />
                : <GitBranch className="h-3.5 w-3.5" />}
              Create session
            </button>
          </>
        )}
      >
        <div className="mb-5">
          <label htmlFor="session-create-name" className="mb-1 block text-sm text-fg-muted">
            Session name (optional)
          </label>
          <input
            id="session-create-name"
            type="text"
            value={sessionName}
            onChange={(event) => {
              setCreateDialogError(null)
              setSessionName(limitTextCharacters(event.target.value, 255))
            }}
            placeholder="e.g. Circle packing research"
            disabled={controlsDisabled}
            className="w-full rounded border border-line bg-bg px-3 py-2 text-sm text-fg placeholder:text-fg-subtle outline-none transition-colors focus:border-athena-400 disabled:cursor-not-allowed disabled:opacity-60"
            autoFocus
          />
        </div>

        <div className="mb-3 flex items-center justify-between gap-3">
          <div className="text-xs text-fg-muted">
            {attachmentSource.state === 'unavailable'
              ? 'Repository attachments unavailable'
              : !attachmentsReady
                ? 'Repository attachments'
                : `${drafts.length} ${drafts.length === 1 ? 'repository attachment' : 'repository attachments'}`}
          </div>
          <button
            type="button"
            onClick={() => setPickerOpen(true)}
            disabled={controlsDisabled || workspacesLoading || !attachmentsReady}
            className="btn-secondary btn-sm"
          >
            <Plus className="h-3.5 w-3.5" />
            Add repository
          </button>
        </div>

        {attachmentSource.state === 'unavailable' ? (
          <CollectionState
            kind="error"
            title="Could not load repository attachments."
            description="Retry before creating this session."
            onRetry={attachmentSource.retry}
          />
        ) : attachmentSource.state === 'loading' || !attachmentsInitialized ? (
          <CenteredLoader className="min-h-32" label="Loading repository attachments" />
        ) : workspacesLoading ? (
          <CenteredLoader className="min-h-32" label="Loading repositories" />
        ) : drafts.length === 0 ? (
          <div className="rounded-lg border border-dashed border-line px-4 py-8 text-center text-sm text-fg-muted">
            This session will start without repository attachments.
          </div>
        ) : (
          <div className="space-y-3">
            {drafts.map((draft) => (
              <DraftAttachmentRow
                labId={labId}
                key={draft.draftId}
                draft={draft}
                workspace={workspaceById.get(draft.workspaceId) ?? null}
                disabled={controlsDisabled}
                onChange={(next) => updateDraft(draft.draftId, next)}
                onRemove={() => {
                  setCreateDialogError(null)
                  setDrafts((current) => current.filter((item) => item.draftId !== draft.draftId))
                }}
              />
            ))}
          </div>
        )}

        {createDialogError ? (
          <div className="mt-4 flex items-start gap-2 rounded-xl border border-error/30 bg-error/10 px-3 py-2 text-sm text-error">
            <AlertCircle className="mt-0.5 h-4 w-4 shrink-0" />
            <span>{createDialogError}</span>
          </div>
        ) : null}
      </StandardDialog>

      <SessionAttachmentPickerDialog
        labId={labId}
        open={pickerOpen}
        workspaces={workspaces}
        workspacesLoading={workspacesLoading}
        labDefaultBranch={labDefaultBranch}
        existingSelections={drafts}
        onClose={() => setPickerOpen(false)}
        onAdd={(attachment) => {
          setDrafts((current) => [
            ...current,
            { ...attachment, draftId: crypto.randomUUID() },
          ])
        }}
      />
    </>
  )
}
