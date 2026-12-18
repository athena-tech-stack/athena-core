import { useClipboard } from '@athena/frontend/useClipboard'
import { Link } from 'react-router-dom'
import { useCurrentUser, useLabs } from '@/api/hooks'
import { syncCommand as buildSyncCommand } from '@/utils/cliCommand'
import { X, Terminal, ArrowRight, Copy, Check } from 'lucide-react'
import { InlineCommandHint } from '@/components/InlineCommandHint'
import CollectionState from '@/components/ui/CollectionState'
import type { Lab } from '@/types'

function labStatusClass(status: Lab['daemon_status']): string {
  if (status === 'connected') return 'status-dot-connected'
  if (status === 'reconnecting') return 'status-dot-reconnecting'
  return 'status-dot-offline'
}

function labStatusTitle(status: Lab['daemon_status']): string {
  if (status === 'connected') return 'Daemon connected'
  if (status === 'reconnecting') return 'Daemon reconnecting'
  return 'Daemon offline'
}

function LabsSkeleton() {
  return (
    <div className="space-y-3" role="status" aria-label="Loading labs">
      {[...Array(3)].map((_, i) => (
        <div key={i} className="border border-line rounded-lg p-4 animate-pulse">
          <div className="flex items-center justify-between">
            <div className="space-y-2">
              <div className="h-4 bg-bg-tertiary rounded w-48" />
              <div className="h-3 bg-bg-tertiary rounded w-32" />
            </div>
            <div className="h-3 bg-bg-tertiary rounded w-20" />
          </div>
        </div>
      ))}
    </div>
  )
}

export default function LabsPage() {
  const userQuery = useCurrentUser()
  const labsQuery = useLabs()
  const { data } = labsQuery
  const user = userQuery.data
  const hasUserSnapshot = user !== undefined
  const hasSnapshot = data !== undefined
  const syncCommand = buildSyncCommand().command
  const { copied, failed, copy: handleCopy, label: copyLabel } = useClipboard(syncCommand, 2000)

  // NOTE: Manual lab creation via UI is hidden for now.
  // Labs are auto-created by `athena sync` which detects the git remote.
  // To re-enable, restore the useState/useCreateLab hooks and the modal below.

  return (
    <div>
      {/* Page Header */}
      <section className="border-b border-line">
        <div className="max-w-5xl mx-auto px-6 py-8">
          <h1 className="font-semibold text-fg text-2xl">Labs</h1>
        </div>
      </section>

      {/* Projects List */}
      <section className="border-b border-line">
        <div className="max-w-5xl mx-auto px-6 py-8">
          {!hasUserSnapshot && !userQuery.isError ? (
            <LabsSkeleton />
          ) : userQuery.isError && !hasUserSnapshot ? (
            <CollectionState
              kind="error"
              title={copyLabel('Unable to load account.')}
              aria-label={copyLabel('Unable to load account.')}
              onRetry={() => userQuery.refetch()}
            />
          ) : !user?.selected_team_id ? (
            <CollectionState
              kind="empty"
              icon={Terminal}
              title={copyLabel('No active team selected.')}
            />
          ) : !hasSnapshot && !labsQuery.isError ? (
            <LabsSkeleton />
          ) : labsQuery.isError && !hasSnapshot ? (
            <CollectionState
              kind="error"
              title={copyLabel('Unable to load labs.')}
              onRetry={() => labsQuery.refetch()}
            />
          ) : data?.labs.length === 0 ? (
            <div className="border border-line rounded-xl p-12 text-center">
              <h3 className="font-semibold text-fg mb-2 text-lg">No labs yet</h3>
              <p className="text-fg-muted text-sm mb-4">Run the sync command in a git repository to create your first lab.</p>
              <div className="inline-flex items-center gap-2 bg-bg-secondary border border-line rounded-lg px-4 py-2.5 font-mono text-sm text-fg">
                <Terminal className="w-4 h-4 text-athena-400 flex-shrink-0" />
                <code><span className="text-athena-400">athena</span>{syncCommand.slice('athena'.length)}</code>
                <button
                  onClick={handleCopy}
                  className="ml-2 text-fg-subtle hover:text-fg transition-colors"
                  title={copyLabel('Copy to clipboard')}
                >
                  {copied ? <Check className="w-3.5 h-3.5 text-success" /> : failed ? <X className="w-3.5 h-3.5 text-error" /> : <Copy className="w-3.5 h-3.5" />}
                </button>
              </div>
            </div>
          ) : (
            <div className="space-y-3">
              {data?.labs.map((lab) => (
                <Link
                  key={lab.id}
                  to={`/app/labs/${lab.id}`}
                  className="group flex min-h-[56px] items-center rounded-lg border border-line px-5 py-3 transition-colors hover:border-line-hover hover:bg-bg-secondary/50"
                >
                  <div className="flex w-full items-center justify-between gap-6">
                    <div className="flex min-w-0 items-center gap-4">
                      <span
                        className={`flex-shrink-0 ${labStatusClass(lab.daemon_status)}`}
                        title={labStatusTitle(lab.daemon_status)}
                      />
                      <div className="min-w-0">
                        <div className="flex min-w-0 items-center gap-4">
                          <h3 className="truncate font-medium text-fg transition-colors group-hover:text-athena-400 text-lg">
                            {lab.name}
                          </h3>
                          <ArrowRight className="w-4 h-4 flex-shrink-0 text-fg-subtle opacity-0 transition-opacity group-hover:opacity-100" />
                        </div>
                        {lab.description && (
                          <p className="mt-1 min-h-5 truncate text-sm text-fg-muted">
                            {lab.description}
                          </p>
                        )}
                      </div>
                    </div>
                    <span className="shrink-0 text-xs text-fg-subtle font-mono">
                      {new Date(lab.created_at).toLocaleDateString('en-US', {
                        month: 'short',
                        day: 'numeric',
                      })}
                    </span>
                  </div>
                </Link>
              ))}

              {/* Subtle add lab hint */}
              <InlineCommandHint
                label="Add another lab with"
                displayCommand={syncCommand}
                copyCommand={syncCommand}
                className="pt-4"
              />
            </div>
          )}
        </div>
      </section>
    </div>
  )
}
