import { useClipboard } from '@athena/frontend/useClipboard'
import {
  X,
  Play,
  Pause,
  Square,
  GitBranch,
  Layers,
  User,
  FileCode2,
  Copy,
  Check,
  ExternalLink,
} from 'lucide-react'

import { ConnectionStatusIndicator } from '@/components/ConnectionStatusIndicator'
import { getRunDotConfig } from '@/constants/runStatus'
import type { Run } from '@/types'
import { runPlanSummary } from '@/utils/runPlan'
import { formatRunTitle } from '@/utils/runTitle'

interface RunViewHeaderProps {
  run: Run | undefined
  rightOffset: number
  placementLabel: string | null
  onOpenRunSession?: () => void
  onOpenBranch: () => void
  effectiveRunListMode: 'all' | 'session'
  onToggleRunListMode?: (mode: 'all' | 'session') => void
  canStart: boolean
  canPause: boolean
  canResume: boolean
  canKill: boolean
  hasBranchProvenance: boolean
  hasRunConfiguration?: boolean
  onOpenConfiguration?: () => void
  startPending: boolean
  pausePending: boolean
  resumePending: boolean
  killPending: boolean
  onStart: (runId: string) => void
  onPause: (runId: string) => void
  onResume: (runId: string) => void
  onKill: (runId: string) => void
}

function RunErrorCopyButton({ error }: { error: string }) {
  const { copied, failed, copy: copyError, label: copyLabel } = useClipboard(error, 2000)

  return (
    <button
      type="button"
      className={`flex h-5 w-5 flex-shrink-0 items-center justify-center rounded transition-colors ${
        copied ? 'text-error' : 'text-error/70 hover:text-error focus:text-error'
      }`}
      title={copyLabel('Copy run error', 'Run error copied')}
      aria-label={copyLabel('Copy run error')}
      onClick={copyError}
    >
      {copied ? <Check className="h-3 w-3 text-success" /> : failed ? <X className="h-3 w-3 text-error" /> : <Copy className="h-3 w-3" />}
      <span className="sr-only" role="status" aria-live="polite">
        {copied ? 'Run error copied' : ''}
      </span>
    </button>
  )
}

export default function RunViewHeader({
  run,
  rightOffset,
  placementLabel,
  onOpenRunSession,
  onOpenBranch,
  effectiveRunListMode,
  onToggleRunListMode,
  canStart,
  canPause,
  canResume,
  canKill,
  hasBranchProvenance,
  hasRunConfiguration = false,
  onOpenConfiguration = () => undefined,
  startPending,
  pausePending,
  resumePending,
  killPending,
  onStart,
  onPause,
  onResume,
  onKill,
}: RunViewHeaderProps) {
  const config = run ? getRunDotConfig(run) : null
  const runHeaderTitle = run ? formatRunTitle(run.run_number, run.name) : ''
  const runError = run?.status === 'failed' ? run.failure?.message : null
  const hasRunControls = Boolean(run && (canStart || canPause || canResume || canKill))
  const hasProvenanceActions = Boolean((hasBranchProvenance && run) || hasRunConfiguration)
  const runControlButtonClass = 'text-fg-muted hover:text-fg transition-colors disabled:opacity-50 disabled:cursor-not-allowed'
  const destructiveRunControlButtonClass = 'text-error hover:text-error/80 transition-colors disabled:opacity-50 disabled:cursor-not-allowed'
  const provenanceButtonClass = 'flex flex-shrink-0 items-center gap-1.5 whitespace-nowrap text-sm text-fg-muted transition-colors hover:text-fg'

  return (
    <div
      className="agent-panel-motion flex h-[var(--panel-topbar-height)] flex-shrink-0 items-center justify-between gap-4 overflow-hidden whitespace-nowrap border-b border-line px-6"
      style={{ paddingRight: rightOffset ? rightOffset + 24 : 24 }}
    >
      <div className="flex min-w-0 items-center overflow-hidden whitespace-nowrap">
        {run && config && (
          <div className="flex min-w-0 items-center gap-3 overflow-hidden whitespace-nowrap text-xs leading-5">
            <span
              className="block min-w-0 flex-1 truncate text-sm font-medium text-fg"
              title={runHeaderTitle}
            >
              {runHeaderTitle}
            </span>
            <div className="flex flex-shrink-0 items-center gap-1.5">
              <div className={`w-2 h-2 rounded-full ${config.dot}`} />
              <span className="text-fg-muted">{config.label}</span>
            </div>
            <span className="flex flex-shrink-0 items-center gap-1 text-fg-muted">
              <Layers className="h-3 w-3 flex-shrink-0" />
              <span>{runPlanSummary(run)}</span>
            </span>
            <span
              className="flex min-w-0 max-w-40 items-center gap-1 text-fg-muted"
              title={`Runtime principal: ${run.principal_user_id ?? 'Deleted user'}. Includes runs launched by controllers on this user's behalf.`}
            >
              <User className="h-3 w-3 flex-shrink-0" />
              <span className="truncate">{run.principal_display_name ?? (run.principal_user_id ? 'Unnamed user' : 'Deleted user')}</span>
            </span>
            {placementLabel && (
              <span
                className="flex-shrink-0 font-mono text-xs leading-5 text-fg-subtle"
                title="Where this run executed"
              >
                {placementLabel}
              </span>
            )}
            <div className="flex-shrink-0">
              <ConnectionStatusIndicator />
            </div>
            {runError && (
              <div className="flex min-w-0 max-w-xs items-center gap-1">
                <span
                  className="block min-w-0 truncate whitespace-nowrap text-xs leading-5 text-error"
                  title={runError}
                >
                  {runError}
                </span>
                <RunErrorCopyButton error={runError} />
              </div>
            )}
          </div>
        )}
      </div>

      <div className="flex flex-shrink-0 items-center gap-2 whitespace-nowrap">
        {onOpenRunSession ? (
          <>
            <button
              type="button"
              onClick={onOpenRunSession}
              className="flex flex-shrink-0 items-center gap-1.5 whitespace-nowrap text-sm text-athena-400 transition-colors hover:text-athena-300"
              title="Open the session that launched this run"
              aria-label="Open run session"
            >
              <ExternalLink className="h-3.5 w-3.5" />
              <span className="text-[12px]">Run session</span>
            </button>
            {(hasRunControls || hasProvenanceActions) && (
              <div className="mx-2 h-4 w-px bg-line" />
            )}
          </>
        ) : null}

        {canStart && run && (
          <button
            type="button"
            onClick={() => onStart(run.id)}
            disabled={startPending}
            className={runControlButtonClass}
            title="Start run"
            aria-label="Start run"
          >
            <Play className="w-4 h-4" />
          </button>
        )}
        {canPause && run && (
          <button
            type="button"
            onClick={() => onPause(run.id)}
            disabled={pausePending}
            className={runControlButtonClass}
            title="Pause run"
            aria-label="Pause run"
          >
            <Pause className="w-4 h-4" />
          </button>
        )}
        {canResume && run && (
          <button
            type="button"
            onClick={() => onResume(run.id)}
            disabled={resumePending}
            className={runControlButtonClass}
            title="Resume run"
            aria-label="Resume run"
          >
            <Play className="w-4 h-4" />
          </button>
        )}
        {canKill && run && (
          <button
            type="button"
            onClick={() => onKill(run.id)}
            disabled={killPending}
            className={destructiveRunControlButtonClass}
            title="Kill run"
            aria-label="Kill run"
          >
            <Square className="w-4 h-4" />
          </button>
        )}

        {hasRunControls && hasProvenanceActions && (
          <div className="mx-2 h-4 w-px bg-line" />
        )}

        {hasBranchProvenance && run ? (
          <button
            onClick={onOpenBranch}
            className={provenanceButtonClass}
            title="Inspect branch provenance"
          >
            <GitBranch className="w-3.5 h-3.5" />
            <span className="text-[12px]">Branch</span>
          </button>
        ) : null}

        {hasRunConfiguration ? (
          <button
            type="button"
            onClick={onOpenConfiguration}
            className={provenanceButtonClass}
            title="View run configuration"
            aria-label="View run configuration"
          >
            <FileCode2 className="w-3.5 h-3.5" />
            <span className="text-[12px]">Configuration</span>
          </button>
        ) : null}

        {(hasRunControls || onOpenRunSession || hasProvenanceActions) && (
          <div className="h-4 w-px bg-line mx-2" />
        )}

        <button
          type="button"
          onClick={() => onToggleRunListMode?.(effectiveRunListMode === 'all' ? 'session' : 'all')}
          disabled={!onToggleRunListMode}
          className={`flex flex-shrink-0 items-center gap-1.5 whitespace-nowrap text-sm transition-colors ${
            effectiveRunListMode === 'all'
              ? 'text-athena-400 hover:text-athena-300'
              : 'text-fg-muted hover:text-fg'
          } disabled:cursor-default disabled:hover:text-athena-400`}
          aria-pressed={effectiveRunListMode === 'all'}
          title={
            !onToggleRunListMode
              ? 'Showing all runs'
              : effectiveRunListMode === 'all'
                ? 'Show only runs from this session'
                : 'Show all lab runs'
          }
        >
          <Layers className="w-3.5 h-3.5" />
          <span className="text-[12px]">All runs</span>
        </button>
      </div>
    </div>
  )
}
