import LoadingSpinner from '@athena/frontend/LoadingSpinner'
import { useEffect, useLayoutEffect, useRef, useState } from 'react'
import { Activity } from 'lucide-react'
import CenteredLoader from '@/components/ui/CenteredLoader'
import StateView from '@/components/ui/StateView'
import type { Event } from '@/types'

interface EventLogProps {
  visible?: boolean
  events: Event[]
  isLoading?: boolean
  isUnavailable?: boolean
  hasNextPage?: boolean
  isFetchingNextPage?: boolean
  onLoadMore?: () => void
  onRetry?: () => void
}

const eventColors: Record<string, string> = {
  metric: 'text-athena-400',
  progress: 'text-success',
  artifact_written: 'text-purple-400',
  attempt_status: 'text-warning',
  run_status: 'text-cyan-400',
  run_resumed: 'text-cyan-400',
  log: 'text-fg',
}

const severityColors: Record<string, string> = {
  debug: 'text-fg-subtle',
  info: 'text-fg',
  success: 'text-success',
  warning: 'text-warning',
  error: 'text-error',
}

// Pad event type to fixed width for alignment
function padType(type: string): string {
  const display = type === 'artifact_written' ? 'artifact' : type === 'attempt_status' ? 'step' : type === 'run_status' ? 'run' : type === 'run_resumed' ? 'resumed' : type === 'log' ? 'log' : type
  return display.padEnd(8)
}

export default function EventLog({
  visible = true,
  events,
  isLoading = false,
  isUnavailable = false,
  hasNextPage,
  isFetchingNextPage,
  onLoadMore,
  onRetry,
}: EventLogProps) {
  const scrollRef = useRef<HTMLDivElement>(null)
  const sentinelRef = useRef<HTMLDivElement>(null)
  const initializedRef = useRef(false)
  const wasVisibleRef = useRef(visible)
  const previousFirstEventIdRef = useRef<string | null>(null)
  const previousLastEventIdRef = useRef<string | null>(null)
  const previousScrollHeightRef = useRef(0)
  const previousScrollTopRef = useRef(0)
  const followNewestRef = useRef(true)
  const [expandedTracebacks, setExpandedTracebacks] = useState<Set<string>>(new Set())

  useLayoutEffect(() => {
    if (!visible) {
      wasVisibleRef.current = false
      return
    }
    const becameVisible = !wasVisibleRef.current
    wasVisibleRef.current = true

    const scroll = scrollRef.current
    if (!scroll) return

    const firstEventId = events[0]?.id ?? null
    const lastEventId = events.at(-1)?.id ?? null
    if (!firstEventId) {
      initializedRef.current = false
      previousFirstEventIdRef.current = null
      previousLastEventIdRef.current = null
      previousScrollHeightRef.current = scroll.scrollHeight
      previousScrollTopRef.current = scroll.scrollTop
      followNewestRef.current = true
      return
    }

    if (!initializedRef.current) {
      scroll.scrollTop = scroll.scrollHeight
      initializedRef.current = true
    } else if (becameVisible) {
      if (followNewestRef.current) {
        scroll.scrollTop = scroll.scrollHeight
      } else if (firstEventId !== previousFirstEventIdRef.current) {
        scroll.scrollTop = previousScrollTopRef.current
          + scroll.scrollHeight - previousScrollHeightRef.current
      } else {
        scroll.scrollTop = previousScrollTopRef.current
      }
    } else if (firstEventId !== previousFirstEventIdRef.current) {
      scroll.scrollTop = previousScrollTopRef.current
        + scroll.scrollHeight - previousScrollHeightRef.current
    } else if (
      lastEventId !== previousLastEventIdRef.current
      && followNewestRef.current
    ) {
      scroll.scrollTop = scroll.scrollHeight
    }

    previousFirstEventIdRef.current = firstEventId
    previousLastEventIdRef.current = lastEventId
    previousScrollHeightRef.current = scroll.scrollHeight
    previousScrollTopRef.current = scroll.scrollTop
    followNewestRef.current = (
      scroll.scrollHeight - scroll.clientHeight - scroll.scrollTop <= 24
    )
  }, [events, expandedTracebacks, visible])

  // IntersectionObserver to trigger loading older events when sentinel enters viewport
  useEffect(() => {
    if (!visible || !hasNextPage || !onLoadMore) return
    const sentinel = sentinelRef.current
    const scroll = scrollRef.current
    if (!sentinel || !scroll) return

    const observer = new IntersectionObserver(
      (entries) => {
        if (entries[0].isIntersecting && !isFetchingNextPage) {
          onLoadMore()
        }
      },
      { root: scroll, threshold: 0.1 }
    )
    observer.observe(sentinel)
    return () => observer.disconnect()
  }, [visible, hasNextPage, isFetchingNextPage, onLoadMore])

  return (
    <div className="h-full min-h-0 flex flex-col">
      <div
        ref={scrollRef}
        role="log"
        aria-label="Run events"
        className="min-h-0 flex-1 overflow-auto font-mono text-xs [overflow-anchor:none]"
        onScroll={(event) => {
          if (!visible) return
          const scroll = event.currentTarget
          followNewestRef.current = (
            scroll.scrollHeight - scroll.clientHeight - scroll.scrollTop <= 24
          )
          previousScrollTopRef.current = scroll.scrollTop
        }}
      >
        {isUnavailable && events.length === 0 ? (
          <StateView
            scope="pane"
            icon={Activity}
            title="Run events unavailable"
            description="Retry to load this run’s event history."
            role="alert"
            onRetry={onRetry}
            className="font-sans"
          />
        ) : isLoading ? (
          <CenteredLoader className="h-full" label="Loading run events" />
        ) : events.length === 0 ? (
          <StateView kind="empty" scope="pane"
            icon={Activity}
            title="No events yet"
            description="Events will appear here as the run progresses"
            className="font-sans"
          />
        ) : (
          <div>
            {/* Sentinel for loading older events */}
            {hasNextPage && (
              <div ref={sentinelRef} className="flex items-center justify-center py-2">
                {isFetchingNextPage ? (
                  <LoadingSpinner label="Loading older events" />
                ) : (
                  <span className="text-[10px] text-fg-subtle">Scroll up for older events</span>
                )}
              </div>
            )}
            {events.map((event) => {
              const color = eventColors[event.event_type] || 'text-fg-muted'
              const time = new Date(event.created_at).toLocaleTimeString('en-US', {
                hour: '2-digit',
                minute: '2-digit',
                second: '2-digit',
                hour12: false,
              })
              const formatted = formatEvent(event)
              const textColor = formatted.colorOverride || 'text-fg'
              const hasTraceback = !!formatted.traceback
              const isExpanded = expandedTracebacks.has(event.id)
              return (
                <div key={event.id}>
                  <div
                    className={`flex items-baseline px-3 py-0.5 transition-colors hover:bg-bg-elevated${hasTraceback ? ' cursor-pointer' : ''}`}
                    onClick={hasTraceback ? () => {
                      setExpandedTracebacks(prev => {
                        const next = new Set(prev)
                        if (next.has(event.id)) next.delete(event.id)
                        else next.add(event.id)
                        return next
                      })
                    } : undefined}
                  >
                    <span className="min-w-0 flex-1 overflow-hidden text-ellipsis whitespace-nowrap">
                      <span className="text-fg-subtle">[{time}]</span>
                      {' '}
                      <span className={color}>{padType(event.event_type)}</span>
                      {' '}
                      <span className={textColor}>{formatted.text}</span>
                      {hasTraceback && (
                        <span className="ml-1 text-[10px] text-fg-subtle">{isExpanded ? '▼' : '▶'}</span>
                      )}
                    </span>
                    <span
                      className="ml-4 shrink-0 tabular-nums text-fg-subtle"
                      title={`Event sequence ${event.run_sequence}`}
                    >
                      #{event.run_sequence}
                    </span>
                  </div>
                  {hasTraceback && isExpanded && (
                    <pre className="px-3 py-1.5 text-[11px] text-error/70 bg-error/5 whitespace-pre-wrap">{formatted.traceback}</pre>
                  )}
                </div>
              )
            })}
          </div>
        )}
      </div>
    </div>
  )
}

function formatEvent(event: Event): { text: string; colorOverride?: string; traceback?: string } {
  // The canonical display text/severity/detail is computed once, server-side
  // (Rust events/responses.rs::event_display_response) and delivered as
  // event.display — consumers just render it, no re-derivation from raw payload.
  return {
    text: event.display.summary,
    colorOverride: severityColors[event.display.severity],
    traceback: event.display.severity === 'error' ? event.display.detail ?? undefined : undefined,
  }
}
