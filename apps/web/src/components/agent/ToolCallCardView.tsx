import { useState } from 'react'
import { ChevronRight, Terminal } from 'lucide-react'
import LoadingSpinner from '@athena/frontend/LoadingSpinner'
import PythonCellResultView from './PythonCellResultView'
import type { AgentOutput, AgentOutputMetadata } from './types'

// Format tool input as key-value pairs
function formatToolInput(input: unknown): string {
  if (!input || typeof input !== 'object') return ''
  try {
    return JSON.stringify(
      input,
      (_, value: unknown) => typeof value === 'bigint' ? value.toString() : value,
      2,
    )
  } catch {
    return String(input)
  }
}

export default function ToolCallCardView({ rawName, displayName, path, input, pendingStatus, toolResult, requestId, approval }: {
  rawName?: string | null
  displayName: string
  path?: string
  input?: unknown
  pendingStatus: { label: string; spinner: boolean } | null
  toolResult?: AgentOutput
  requestId?: string
  approval?: AgentOutputMetadata['approval']
}) {
  const [expanded, setExpanded] = useState(false)
  const isError = toolResult?.metadata?.is_error === true
  const isPythonCell = rawName === 'athena_python'
  const pythonCode =
    isPythonCell && input && typeof input === 'object' && 'code' in input && typeof (input as { code?: unknown }).code === 'string'
      ? (input as { code: string }).code
      : null
  return (
    <div data-request-id={approval?.requestId ?? requestId} className="ml-6 bg-bg-secondary border border-line rounded-lg overflow-hidden">
      <button
        type="button"
        aria-expanded={expanded}
        onClick={() => setExpanded(!expanded)}
        className="w-full flex items-center gap-2 px-3 py-2 text-xs text-fg-muted hover:bg-bg-tertiary/50 transition-colors"
      >
        <Terminal className="w-3.5 h-3.5 flex-shrink-0" />
        <span className="font-medium">{displayName}</span>
        {typeof path === 'string' && (
          <span className="text-fg-subtle truncate">{path}</span>
        )}
        {pendingStatus && (
          <span className="ml-auto flex items-center gap-1 text-[10px] text-fg-subtle">
            {pendingStatus.spinner && (
              <LoadingSpinner label="Tool running" size="xs" tone="current" />
            )}
            {pendingStatus.label}
          </span>
        )}
        <ChevronRight className={`w-3.5 h-3.5 ${pendingStatus ? '' : 'ml-auto'} flex-shrink-0 transition-transform ${expanded ? 'rotate-90' : ''}`} />
      </button>
      {expanded && (
        <div className="border-t border-line bg-bg max-h-64 overflow-y-auto">
          {/* Raw tool name for debugging */}
          {rawName && <div className="px-3 pt-2 text-[10px] text-fg-subtle font-mono">{rawName}</div>}

          {approval?.decision && (
            <div className="px-3 pt-2 text-xs text-fg-subtle">Approval · {approval.decision}</div>
          )}

          {/* Tool input */}
          {input != null && (
            <div className="px-3 py-2">
              <div className="text-[10px] uppercase tracking-wider text-fg-subtle mb-1">
                {pythonCode != null ? 'Code' : 'Input'}
              </div>
              <pre className="text-xs text-fg-muted whitespace-pre-wrap break-all font-mono bg-bg-tertiary rounded p-2">
                {pythonCode ?? formatToolInput(input)}
              </pre>
            </div>
          )}

          {/* Tool result */}
          {toolResult && (
            <div className="px-3 py-2">
              <div className={`text-[10px] uppercase tracking-wider mb-1 ${isError ? 'text-error' : 'text-fg-subtle'}`}>
                {isError ? 'Error' : 'Result'}
              </div>
              {isPythonCell ? (
                <PythonCellResultView content={toolResult.content} isError={isError} />
              ) : (
                <pre className={`text-xs whitespace-pre-wrap break-all font-mono rounded p-2 ${
                  isError ? 'text-error bg-error/5 border border-error/20' : 'text-fg-muted bg-bg-tertiary'
                }`}>
                  {toolResult.content}
                </pre>
              )}
            </div>
          )}

          {/* Pending indicator when no result yet */}
          {!toolResult && (
            <div className="px-3 py-2 text-xs text-fg-subtle italic">
              {pendingStatus?.label ?? 'Running'}
              {pendingStatus?.spinner ? '...' : ''}
            </div>
          )}
        </div>
      )}
    </div>
  )
}
