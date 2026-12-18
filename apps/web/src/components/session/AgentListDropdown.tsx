import { useClipboard } from '@athena/frontend/useClipboard'
import { useEffect, useRef, useState } from 'react'
import { Check, Copy, GalleryVerticalEnd, X } from 'lucide-react'

import { useDismissibleSurface } from '@/components/ui/useDismissibleSurface'
import {
  agentPreviewLabel,
  formatAgentActivity,
  isOptimisticTranscriptId,
  transcriptActivityTone,
} from './sessionPanelProjections'
import type { SessionTranscriptTab } from './sessionPanelTypes'

interface AgentListDropdownProps {
  transcripts: SessionTranscriptTab[]
  selectedTranscriptId: string | null
  readOnly?: boolean
  closePending?: boolean
  onSelect: (transcriptId: string) => void
  onCloseAgent: (transcriptId: string) => void
  onDismissSubagent?: (transcriptId: string) => void
}

function DropdownCopyButton({
  transcriptId,
  displayName,
}: {
  transcriptId: string
  displayName: string
}) {
  const { copied, failed, copy, label } = useClipboard(transcriptId, 2000)
  return (
    <button
      type="button"
      aria-label={label(`Copy Agent ID for ${displayName}`)}
      title={label('Copy Agent ID', 'Agent ID copied')}
      className={`flex h-5 w-5 shrink-0 items-center justify-center rounded transition ${
        copied || failed
          ? 'text-success opacity-100'
          : 'text-fg-muted opacity-0 hover:text-fg group-hover:opacity-100 focus:opacity-100'
      }`}
      onClick={(event) => {
        event.stopPropagation()
        copy()
      }}
    >
      {copied ? (
        <Check className="h-3 w-3 flex-shrink-0" />
      ) : (
        <Copy className="h-3 w-3 flex-shrink-0" />
      )}
    </button>
  )
}

export default function AgentListDropdown({
  transcripts,
  selectedTranscriptId,
  readOnly = false,
  closePending = false,
  onSelect,
  onCloseAgent,
  onDismissSubagent,
}: AgentListDropdownProps) {
  const [open, setOpen] = useState(false)
  const containerRef = useRef<HTMLDivElement>(null)
  const closeTimerRef = useRef<number | null>(null)

  const cancelClose = () => {
    if (closeTimerRef.current !== null) {
      window.clearTimeout(closeTimerRef.current)
      closeTimerRef.current = null
    }
  }

  const scheduleClose = () => {
    cancelClose()
    closeTimerRef.current = window.setTimeout(() => {
      closeTimerRef.current = null
      setOpen(false)
    }, 120)
  }

  useEffect(() => cancelClose, [])

  useDismissibleSurface({
    enabled: open,
    surface: containerRef,
    onDismiss: () => {
      cancelClose()
      setOpen(false)
    },
  })

  useEffect(() => {
    if (!open) return
    const handlePointerDown = (event: MouseEvent) => {
      if (containerRef.current && !containerRef.current.contains(event.target as Node)) {
        cancelClose()
        setOpen(false)
      }
    }
    document.addEventListener('mousedown', handlePointerDown)
    return () => document.removeEventListener('mousedown', handlePointerDown)
  }, [open])

  return (
    <div
      ref={containerRef}
      className="relative flex h-full flex-shrink-0 items-center"
      onMouseEnter={() => {
        cancelClose()
        setOpen(true)
      }}
      onMouseLeave={scheduleClose}
    >
      <button
        type="button"
        aria-label="All agents"
        aria-haspopup="menu"
        aria-expanded={open}
        title="All agents"
        onClick={() => setOpen((current) => !current)}
        className={`-mb-px ml-1 flex h-full flex-shrink-0 items-center border-b-2 border-transparent px-1 transition ${
          open ? 'text-fg' : 'text-fg-muted hover:text-fg'
        }`}
      >
        <GalleryVerticalEnd className="h-3.5 w-3.5" />
      </button>

      {open ? (
        <div className="absolute right-0 top-full z-50 pt-1">
          <div
            role="menu"
            aria-label="Session agents"
            className="max-h-80 w-72 overflow-y-auto rounded-lg border border-line bg-bg-secondary shadow-elevated"
          >
            {transcripts.map((transcript) => {
              const active = transcript.id === selectedTranscriptId
              const activityTone = transcriptActivityTone(transcript)
              const hasActivity = activityTone !== null
              const activityLabel =
                activityTone === 'waiting'
                  ? 'Waiting'
                  : formatAgentActivity(transcript.activity, transcript.active_tools)
              const isSubagent = Boolean(transcript.parent_agent_id)
              const preview = agentPreviewLabel(transcript)

              return (
                <div
                  key={transcript.id}
                  className={`group flex min-w-0 items-center gap-2 px-3 py-2 text-xs transition-colors ${
                    active
                      ? 'bg-athena-500/10 hover:bg-athena-500/15'
                      : 'hover:bg-bg-elevated'
                  }`}
                >
                  <button
                    type="button"
                    role="menuitemradio"
                    aria-checked={active}
                    aria-label={`${transcript.ordinal}. ${preview.text}`}
                    title={`${transcript.ordinal}. ${preview.text}`}
                    onClick={() => {
                      cancelClose()
                      onSelect(transcript.id)
                      setOpen(false)
                    }}
                    className="flex min-w-0 flex-1 items-baseline gap-2 text-left"
                  >
                    <span
                      className={`shrink-0 font-mono text-[11px] ${
                        active ? 'text-athena-400' : 'text-fg-subtle'
                      }`}
                    >
                      {transcript.ordinal}.
                    </span>
                    <span
                      className={`min-w-0 flex-1 truncate ${
                        active
                          ? 'text-fg'
                          : preview.muted
                            ? 'text-fg-subtle'
                            : 'text-fg-muted group-hover:text-fg'
                      }`}
                    >
                      {preview.text}
                    </span>
                  </button>

                  {activityLabel ? (
                    <span className="shrink-0 text-[10px] text-fg-subtle">
                      {activityLabel}
                    </span>
                  ) : null}

                  {activityTone === 'waiting' ? (
                    <span
                      aria-hidden="true"
                      className="h-1.5 w-1.5 shrink-0 rounded-full bg-amber-400"
                    />
                  ) : activityTone === 'running' ? (
                    <span
                      aria-hidden="true"
                      className="h-1.5 w-1.5 shrink-0 rounded-full bg-athena-500/70 animate-pulse"
                    />
                  ) : null}

                  {!readOnly && !isOptimisticTranscriptId(transcript.id) ? (
                    <DropdownCopyButton
                      transcriptId={transcript.id}
                      displayName={transcript.display_name}
                    />
                  ) : null}

                  {!readOnly ? (
                    <button
                      type="button"
                      aria-label={
                        isSubagent
                          ? `Go back from ${transcript.display_name} in list`
                          : `Close ${transcript.display_name} from list`
                      }
                      title={
                        isSubagent
                          ? 'Go back'
                          : !transcript.is_open
                            ? `${transcript.display_name} is closed`
                            : hasActivity
                              ? 'Agent has active work'
                              : `Close ${transcript.display_name}`
                      }
                      className="flex h-5 w-5 shrink-0 items-center justify-center rounded text-fg-muted opacity-0 transition hover:text-fg disabled:cursor-not-allowed disabled:opacity-30 group-hover:opacity-100 focus:opacity-100"
                      disabled={!isSubagent && (!transcript.is_open || hasActivity || closePending)}
                      onClick={(event) => {
                        event.stopPropagation()
                        if (isSubagent) {
                          cancelClose()
                          onDismissSubagent?.(transcript.id)
                          setOpen(false)
                        } else {
                          onCloseAgent(transcript.id)
                        }
                      }}
                    >
                      <X className="h-3 w-3 flex-shrink-0" />
                    </button>
                  ) : null}
                </div>
              )
            })}
          </div>
        </div>
      ) : null}
    </div>
  )
}
