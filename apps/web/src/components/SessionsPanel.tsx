import { useEffect, useRef, useState } from 'react'
import { Bot, Trash2 } from 'lucide-react'

import { useDeleteSession, useSessionDeletePreview } from '@/api/hooks'
import CenteredLoader from '@/components/ui/CenteredLoader'
import StandardDialog from '@/components/ui/StandardDialog'
import CollectionState from '@/components/ui/CollectionState'
import type { SessionSummary } from '@/types'
import { HomePanelShell, HomePanelSkeleton } from './HomePanelShell'
import { SessionAddTile } from './SessionAddTile'
import { checkoutBoxClass } from './sessionCheckout'

interface SessionsPanelProps {
  sessions?: SessionSummary[]
  activeSession?: SessionSummary | null
  isLoading?: boolean
  labId?: string | null
  canManageSessions?: boolean
  onSelectSession?: ((sessionId: string) => void) | undefined
  onCreateSession?: (() => void) | undefined
  onSessionDeleted?: ((sessionId: string) => void) | undefined
}

function SessionTile({
  session,
  isSelected,
  isLinked,
  onSelectSession,
  onRequestDelete,
}: {
  session: SessionSummary
  isSelected: boolean
  isLinked: boolean
  onSelectSession?: ((sessionId: string) => void) | undefined
  onRequestDelete?: ((session: SessionSummary) => void) | undefined
}) {
  const sessionTitle = session.title.trim() || 'Session'

  return (
    <div className="group relative">
      <button
        type="button"
        aria-pressed={isSelected}
        aria-label={`${isSelected ? 'Selected' : 'Select'} session ${sessionTitle}`}
        title={sessionTitle}
        onClick={() => {
          if (!isSelected) onSelectSession?.(session.id)
        }}
        className={`block w-full overflow-hidden rounded-md border px-2.5 py-2 pr-8 text-left transition-colors ${
          isSelected ? 'cursor-default' : 'cursor-pointer'
        } ${checkoutBoxClass(isSelected)}`}
      >
        <div className="flex h-[15px] items-center">
          {isLinked ? (
            <span className="font-mono text-[9px] font-medium uppercase tracking-[0.16em] text-athena-400/70">
              LINKED
            </span>
          ) : null}
        </div>
        <div className="mt-1 flex min-w-0 items-center text-xs">
          <span className="truncate font-mono text-athena-400">{sessionTitle}</span>
        </div>
      </button>
      {onRequestDelete ? (
        <button
          type="button"
          aria-label={`Delete session ${sessionTitle}`}
          title="Delete session"
          className="absolute right-1.5 top-1.5 rounded p-1 text-fg-muted opacity-0 transition hover:text-error group-hover:opacity-100 focus:opacity-100"
          onClick={(event) => {
            event.stopPropagation()
            onRequestDelete(session)
          }}
        >
          <Trash2 className="h-3.5 w-3.5" />
        </button>
      ) : null}
    </div>
  )
}

function SessionDeleteDialog({
  labId,
  pendingSession,
  onClose,
  onDeleted,
}: {
  labId: string
  pendingSession: SessionSummary | null
  onClose: () => void
  onDeleted?: ((sessionId: string) => void) | undefined
}) {
  const deleteSessionMutation = useDeleteSession()
  const [deleteDialogError, setDeleteDialogError] = useState<string | null>(null)
  const pendingSessionId = pendingSession?.id ?? null
  const deleteOperationSessionId = useRef<string | null>(null)
  const {
    data: deletePreview,
    isLoading: deletePreviewLoading,
    error: deletePreviewError,
    refetch: refetchDeletePreview,
  } = useSessionDeletePreview(labId, pendingSessionId, {
    enabled: Boolean(pendingSessionId),
  })
  const deletePreviewUnavailable = deletePreview === undefined && Boolean(deletePreviewError)
  const deleteBlocked = deletePreview?.can_archive_now === false

  useEffect(() => {
    setDeleteDialogError(null)
    if (pendingSessionId !== deleteOperationSessionId.current) {
      deleteOperationSessionId.current = pendingSessionId
    }
  }, [pendingSessionId])

  const closeDeleteDialog = () => {
    if (deleteSessionMutation.isPending) return
    setDeleteDialogError(null)
    onClose()
  }

  const confirmDeleteSession = async () => {
    if (!pendingSessionId) return
    setDeleteDialogError(null)
    try {
      await deleteSessionMutation.mutateAsync({
        labId,
        sessionId: pendingSessionId,
        operationId: pendingSessionId,
      })
      onClose()
      onDeleted?.(pendingSessionId)
    } catch (error) {
      setDeleteDialogError(
        error instanceof Error ? error.message : 'Failed to delete session.',
      )
    }
  }

  return (
    <StandardDialog
      open={pendingSession !== null}
      title="Delete Session"
      description="It cannot be reopened. Existing runs and artifacts are unchanged."
      icon={<Trash2 className="h-4 w-4" />}
      tone="danger"
      size="lg"
      role="alertdialog"
      onClose={closeDeleteDialog}
      footer={(
        <>
          <button
            type="button"
            onClick={closeDeleteDialog}
            className="btn-secondary btn-sm"
            disabled={deleteSessionMutation.isPending}
          >
            Cancel
          </button>
          <button
            type="button"
            onClick={() => { void confirmDeleteSession() }}
            className="btn-danger btn-sm"
            disabled={
              deleteSessionMutation.isPending
              || (deletePreviewLoading && deletePreview === undefined)
              || deletePreviewUnavailable
              || deleteBlocked
              || !pendingSessionId
            }
          >
            Delete session
          </button>
        </>
      )}
    >
      <div className="space-y-3">
        {pendingSession ? (
          <p className="truncate text-sm font-medium text-fg" title={pendingSession.title}>
            {pendingSession.title.trim() || 'Session'}
          </p>
        ) : null}

        {deletePreviewLoading && deletePreview === undefined ? (
          <CenteredLoader
            className="min-h-14"
            label="Loading session delete preview"
            size="sm"
          />
        ) : null}

        {deleteBlocked ? (
          <div className="rounded-xl border border-error/30 bg-error/10 px-4 py-3 text-sm text-error">
            <p className="font-medium">Session cannot be archived right now.</p>
          </div>
        ) : null}

        {deletePreviewUnavailable ? (
          <CollectionState
            kind="error"
            title="Unable to load session delete preview."
            onRetry={() => refetchDeletePreview()}
            className="p-4"
          />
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

export function SessionsPanel({
  sessions = [],
  activeSession = null,
  isLoading,
  labId = null,
  canManageSessions = false,
  onSelectSession,
  onCreateSession,
  onSessionDeleted,
}: SessionsPanelProps) {
  const [pendingSession, setPendingSession] = useState<SessionSummary | null>(null)
  const linkedSession = activeSession
    && !sessions.some((session) => session.id === activeSession.id)
    ? activeSession
    : null
  const displaySessions = linkedSession ? [linkedSession, ...sessions] : sessions

  if (isLoading) {
    return <HomePanelSkeleton />
  }

  return (
    <>
      <HomePanelShell title="Sessions" icon={Bot}>
        <div className="grid gap-2 sm:grid-cols-2">
          {displaySessions.map((session) => {
            const isLinked = session.id === linkedSession?.id
            return (
              <SessionTile
                key={session.id}
                session={session}
                isSelected={session.id === activeSession?.id}
                isLinked={isLinked}
                onSelectSession={onSelectSession}
                onRequestDelete={
                  labId && canManageSessions && !isLinked ? setPendingSession : undefined
                }
              />
            )
          })}
          {canManageSessions ? (
            <SessionAddTile onCreateSession={onCreateSession} />
          ) : null}
        </div>
      </HomePanelShell>

      {labId && canManageSessions ? (
        <SessionDeleteDialog
          labId={labId}
          pendingSession={pendingSession}
          onClose={() => setPendingSession(null)}
          onDeleted={onSessionDeleted}
        />
      ) : null}
    </>
  )
}
