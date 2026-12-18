import { useSurfaceActive } from '@/context/SurfaceActivityContext'
import RetryButton from '@athena/frontend/RetryButton'
import LoadingSpinner from '@athena/frontend/LoadingSpinner'
import { useMemo, useState, useRef, useEffect, useLayoutEffect } from 'react'
import { useRuns } from '@/api/hooks'
import { useAgentAttachmentsOptional } from '@/context/AgentAttachmentContext'
import { AlertCircle, Eye, Shield, Package, Activity, Layers } from 'lucide-react'
import { getRunDotConfig } from '@/constants/runStatus'
import { runColorForNumber } from '@/constants/runColors'
import type { RunSummary } from '@/types'
import CenteredLoader from '@/components/ui/CenteredLoader'
import PanelResizeHandle from '@/components/ui/PanelResizeHandle'
import { runSourceRef } from '@/utils/runSource'
import { runPlanSummary } from '@/utils/runPlan'
import { formatRunTitle } from '@/utils/runTitle'
import CompactSearchField from '@/components/ui/CompactSearchField'
import type { Attachment } from '@/types/attachments'
import RunSourceLabel from './RunSourceLabel'
import RunPaneHeader from './RunPaneHeader'
import type { RunInteractionOptions } from './useRunViewSelection'

type ExclusiveType = 'gates' | 'artifacts' | 'events'

interface RunsSidebarProps {
  labId: string
  selectedRunId: string | null
  selectedRunIds?: ReadonlySet<string>
  eyeRunIds: ReadonlySet<string>
  activeExclusive: { type: ExclusiveType; runId: string } | null
  scope?: 'all' | 'session'
  sessionId?: string | null
  selectedRunFallback?: RunSummary | null
  onAvailableRunIdsChange?: (runIds: string[]) => void
  onSelectRun: (runId: string) => void
  onInteractRun: (runId: string, options: RunInteractionOptions) => void
  onToggleEye: (runId: string, options: RunInteractionOptions) => void
  onToggleExclusive: (type: ExclusiveType, runId: string) => void
  width: number
  onResizeStart: () => void
  /** Highlight the resize handle while an active drag is in progress */
  isResizing?: boolean
  /** When true, animate sidebar contents in on first mount */
  animateIn?: boolean
  /** Mount the sidebar logic without rendering visible chrome. */
  hidden?: boolean
}

const toggleButtons = [
  { type: 'eye' as const, icon: Eye, color: 'purple', label: 'Inspectors' },
  { type: 'gates' as const, icon: Shield, color: 'orange', label: 'Gates' },
  { type: 'artifacts' as const, icon: Package, color: 'green', label: 'Artifacts' },
  { type: 'events' as const, icon: Activity, color: 'blue', label: 'Events' },
]

const colorClasses: Record<string, { default: string; active: string }> = {
  purple: { default: 'text-purple-400', active: 'bg-purple-500/20 border-purple-500/30' },
  orange: { default: 'text-orange-400', active: 'bg-orange-500/20 border-orange-500/30' },
  green: { default: 'text-green-400', active: 'bg-green-500/20 border-green-500/30' },
  blue: { default: 'text-blue-400', active: 'bg-blue-500/20 border-blue-500/30' },
}

function runMatchesSearch(run: RunSummary, searchQuery: string): boolean {
  const normalizedQuery = searchQuery.trim().toLowerCase()
  if (!normalizedQuery) return true
  const ref = runSourceRef(run)
  const sourceValue = ref.kind === 'branch' ? ref.branch_name : ref.commit_sha
  return formatRunTitle(run.run_number, run.name).toLowerCase().includes(normalizedQuery)
    || sourceValue.toLowerCase().includes(normalizedQuery)
    || run.workflow_key.toLowerCase().includes(normalizedQuery)
}

export default function RunsSidebar({
  labId,
  selectedRunId,
  selectedRunIds,
  eyeRunIds,
  activeExclusive,
  scope = 'all',
  sessionId = null,
  selectedRunFallback = null,
  onAvailableRunIdsChange,
  onSelectRun,
  onInteractRun,
  onToggleEye,
  onToggleExclusive,
  width,
  onResizeStart,
  isResizing = false,
  animateIn,
  hidden = false,
}: RunsSidebarProps) {
  const surfaceActive = useSurfaceActive()
  const attachmentsContext = useAgentAttachmentsOptional()
  const canAttach = attachmentsContext?.canAttach ?? false
  const {
    data: runsData,
    isLoading,
    isError,
    refetch,
    fetchNextPage,
    hasNextPage,
    isFetchingNextPage,
  } = useRuns(labId, {
    scope,
    sessionId,
  })
  const hasSnapshot = runsData !== undefined
  const [searchQuery, setSearchQuery] = useState('')
  const scrollContainerRef = useRef<HTMLDivElement>(null)
  const [loadMoreSentinel, setLoadMoreSentinel] = useState<HTMLDivElement | null>(null)

  const runs = useMemo(
    () => runsData?.pages.flatMap(p => p.runs) ?? [],
    [runsData]
  )
  const filteredRuns = useMemo(
    () => runs.filter((run) => runMatchesSearch(run, searchQuery)),
    [runs, searchQuery],
  )
  const visibleRuns = useMemo(() => {
    const fallbackMatches = selectedRunFallback
      && !runs.some((run) => run.id === selectedRunFallback.id)
      && runMatchesSearch(selectedRunFallback, searchQuery)
    return fallbackMatches ? [selectedRunFallback, ...filteredRuns] : filteredRuns
  }, [filteredRuns, runs, searchQuery, selectedRunFallback])

  useLayoutEffect(() => {
    if (!hasSnapshot) return
    onAvailableRunIdsChange?.(runs.map((run) => run.id))
  }, [hasSnapshot, onAvailableRunIdsChange, runs])

  // Keyboard navigation (ArrowUp/ArrowDown)
  useEffect(() => {
    if (!surfaceActive) return
    const handleKeyDown = (e: KeyboardEvent) => {
      if (e.defaultPrevented) return
      if (e.target instanceof HTMLInputElement || e.target instanceof HTMLTextAreaElement) return
      if (e.key !== 'ArrowUp' && e.key !== 'ArrowDown') return
      if (visibleRuns.length === 0) return

      e.preventDefault()
      const currentIndex = visibleRuns.findIndex(r => r.id === selectedRunId)
      let nextIndex: number
      if (e.key === 'ArrowUp') {
        nextIndex = currentIndex <= 0 ? 0 : currentIndex - 1
      } else {
        nextIndex = currentIndex >= visibleRuns.length - 1 ? visibleRuns.length - 1 : currentIndex + 1
      }
      if (nextIndex !== currentIndex) {
        onSelectRun(visibleRuns[nextIndex].id)
        const el = document.querySelector(`[data-run-id="${visibleRuns[nextIndex].id}"]`)
        el?.scrollIntoView({ block: 'nearest' })
      }
    }
    window.addEventListener('keydown', handleKeyDown)
    return () => window.removeEventListener('keydown', handleKeyDown)
  }, [surfaceActive, onSelectRun, selectedRunId, visibleRuns])

  // IntersectionObserver for infinite scroll
  useEffect(() => {
    if (!hasNextPage || !loadMoreSentinel) return

    const observer = new IntersectionObserver(
      (entries) => {
        if (entries[0].isIntersecting && !isFetchingNextPage) {
          fetchNextPage()
        }
      },
      {
        root: scrollContainerRef.current,
        threshold: 0.1,
      }
    )
    observer.observe(loadMoreSentinel)
    return () => observer.disconnect()
  }, [fetchNextPage, hasNextPage, isFetchingNextPage, loadMoreSentinel])

  if (hidden) {
    return null
  }

  if (isLoading && !hasSnapshot) {
    return (
      <div className="border-r border-line bg-bg flex flex-col relative flex-shrink-0" style={{ width }}>
        <CenteredLoader className="flex-1" label="Loading runs" />
        <PanelResizeHandle
          side="right"
          isResizing={isResizing}
          onMouseDown={onResizeStart}
        />
      </div>
    )
  }

  if (isError && !hasSnapshot) {
    return (
      <div className="border-r border-line bg-bg flex flex-col relative flex-shrink-0" style={{ width }}>
        <div className="flex flex-1 flex-col items-center justify-center px-6 text-center">
          <AlertCircle className="mb-2 h-5 w-5 text-fg-subtle" />
          <p className="text-sm text-fg-muted">Unable to load runs</p>
          <RetryButton
            type="button"
            className="mt-3 text-xs"
            onClick={() => refetch()}
          >
            Retry
          </RetryButton>
        </div>
        <PanelResizeHandle
          side="right"
          isResizing={isResizing}
          onMouseDown={onResizeStart}
        />
      </div>
    )
  }

  return (
    <div
      className={`bg-bg flex flex-col relative flex-shrink-0 border-r ${
        animateIn ? 'border-transparent' : 'border-line'
      }`}
      style={{
        width,
        ...(animateIn ? { transition: 'border-color 0.6s ease-out 0.08s', borderColor: undefined } : {}),
      }}
      ref={(el) => {
        // After mount, transition border from transparent → line color
        if (animateIn && el) {
          requestAnimationFrame(() => { el.style.borderColor = '' ; el.classList.replace('border-transparent', 'border-line') })
        }
      }}
    >
      {/* Resize handle */}
      <PanelResizeHandle
        side="right"
        isResizing={isResizing}
        onMouseDown={onResizeStart}
      />
      {/* Search */}
      <RunPaneHeader className={animateIn ? 'animate-fade-in' : undefined} style={animateIn ? { animationDelay: '0.08s', animationFillMode: 'both' } : undefined}>
        <CompactSearchField
          value={searchQuery}
          onChange={setSearchQuery}
          placeholder="Search runs..."
          className="min-w-0 flex-1"
        />
      </RunPaneHeader>

      {/* Run list */}
      <div
        ref={scrollContainerRef}
        className={`flex-1 overflow-y-auto px-3 py-2.5 space-y-2 ${animateIn ? 'sidebar-stagger' : ''}`}
      >
        {visibleRuns.map((run) => {
          const isSelected = selectedRunIds ? selectedRunIds.has(run.id) : run.id === selectedRunId
          const config = getRunDotConfig(run)
          const hasEye = eyeRunIds.has(run.id)
          const hasExclusive = activeExclusive?.runId === run.id
          const runTitle = formatRunTitle(run.run_number, run.name)
          const runTitlePrefix = `#${run.run_number} · `
          const runAttachment: Attachment = {
            type: 'run',
            runId: run.id,
            runName: run.name,
            runNumber: run.run_number,
            status: run.status,
            nodeCount: run.node_count ?? 0,
            ...(run.failure ? { errorMessage: run.failure.message } : {}),
          }
          const isRunAttached = attachmentsContext?.isAttached(runAttachment) ?? false

          return (
            <div
              key={run.id}
              data-run-id={run.id}
              onClick={(e) => {
                // Shift+click attaches to agent regardless of inspector state.
                if (e.shiftKey && !e.metaKey && !e.ctrlKey && attachmentsContext && canAttach) {
                  e.preventDefault()
                  if (isRunAttached) {
                    attachmentsContext.removeAttachment(runAttachment)
                  } else {
                    attachmentsContext.addAttachment(runAttachment)
                  }
                  return
                }
                onInteractRun(run.id, {
                  shiftKey: e.shiftKey,
                  metaKey: e.metaKey,
                  ctrlKey: e.ctrlKey,
                  orderedRunIds: visibleRuns.map((candidate) => candidate.id),
                })
              }}
              className={`overflow-hidden border rounded-lg px-3 py-2.5 transition-colors cursor-pointer group select-none ${
                isRunAttached
                  ? 'border-athena-500/35 bg-athena-500/10 ring-1 ring-inset ring-athena-500/30'
                  : isSelected
                  ? 'border-athena-500/50 bg-athena-500/5'
                  : 'border-line hover:border-line-hover hover:bg-bg-secondary/50'
              }`}
              title={
                canAttach
                  ? `${runTitle} (Shift+click to ${isRunAttached ? 'detach' : 'attach'} from agent)`
                  : runTitle
              }
            >
              {/* Row 1: Run info + toggle buttons */}
              <div className="flex items-center justify-between">
                <div className="flex items-center gap-3 min-w-0 flex-1">
                  <div className={`w-2 h-2 rounded-full flex-shrink-0 ${config.dot}`} />
                  <div className="min-w-0 flex-1">
                    <span
                      className={`block truncate text-sm font-medium text-fg ${isSelected ? '' : 'group-hover:text-athena-400'} transition-colors`}
                      title={runTitle}
                    >
                      <span className="text-fg-muted font-normal">{runTitlePrefix}</span>
                      {runTitle.slice(runTitlePrefix.length)}
                    </span>
                  </div>
                </div>

                {/* Toggle buttons */}
                <div className="flex items-center gap-1.5 flex-shrink-0 ml-2">
                  {toggleButtons.map(({ type, icon: Icon, color, label }) => {
                    let isActive = false
                    if (type === 'eye') {
                      isActive = hasEye
                    } else {
                      isActive = hasExclusive && activeExclusive?.type === type
                    }

                    // A Run number has one canonical color across every surface.
                    if (type === 'eye') {
                      const eyeColor = runColorForNumber(run.run_number)

                      return (
                        <button
                          key={type}
                          onClick={(e) => {
                            e.stopPropagation()
                            if (e.shiftKey) e.preventDefault()
                            onToggleEye(run.id, {
                              shiftKey: e.shiftKey,
                              metaKey: e.metaKey,
                              ctrlKey: e.ctrlKey,
                              orderedRunIds: visibleRuns.map((candidate) => candidate.id),
                            })
                          }}
                          className={`relative flex items-center justify-center w-7 h-7 rounded-full transition-all ${
                            isActive
                              ? 'border'
                              : 'text-fg-muted hover:text-fg hover:bg-bg-tertiary border border-transparent'
                          }`}
                          style={isActive ? {
                            borderColor: eyeColor + '4d',
                            backgroundColor: eyeColor + '33',
                            color: eyeColor,
                          } : undefined}
                          title={`${label} (Cmd/Ctrl+click to compare; Cmd/Ctrl+Shift+click for a range)`}
                        >
                          <Icon className="w-3.5 h-3.5" />
                        </button>
                      )
                    }

                    const colors = colorClasses[color]
                    return (
                      <button
                        key={type}
                        onClick={(e) => {
                          e.stopPropagation()
                          onToggleExclusive(type, run.id)
                        }}
                        className={`relative flex items-center justify-center w-7 h-7 rounded-full transition-all ${
                          isActive
                            ? `${colors.active} border`
                            : 'text-fg-muted hover:text-fg hover:bg-bg-tertiary border border-transparent'
                        }`}
                        title={label}
                      >
                        <Icon className={`w-3.5 h-3.5 ${isActive ? colors.default : ''}`} />
                      </button>
                    )
                  })}
                </div>
              </div>

              {/* Row 2: Metadata */}
              <div className="mt-1 flex min-w-0 items-center gap-3 overflow-hidden pl-5 text-[11px] text-fg-muted">
                <span className="flex items-center gap-1 flex-shrink-0">
                  <Layers className="w-3 h-3" />
                  {runPlanSummary(run)}
                </span>
                <RunSourceLabel run={run} compactBranch />
                <span className="ml-auto flex-shrink-0 whitespace-nowrap text-fg-subtle font-mono">
                  {new Date(run.created_at).toLocaleDateString('en-US', {
                    month: 'short',
                    day: 'numeric',
                    hour: '2-digit',
                    minute: '2-digit',
                  })}
                </span>
              </div>
            </div>
          )
        })}

        {/* Infinite scroll sentinel */}
        {hasNextPage && (
          <div ref={setLoadMoreSentinel} className="flex items-center justify-center py-3">
            {isFetchingNextPage ? (
              <LoadingSpinner label="Loading more runs" />
            ) : (
              <span className="text-xs text-fg-subtle">Scroll for more</span>
            )}
          </div>
        )}

        {visibleRuns.length === 0 && (
          <div className="py-8 text-center text-xs text-fg-muted">
            {searchQuery ? 'No runs match your search' : 'No runs'}
          </div>
        )}
      </div>
    </div>
  )
}
