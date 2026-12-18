import { formatBytes } from '@athena/frontend/format'
import { ChevronDown, ChevronRight, FileText } from 'lucide-react'
import { useState } from 'react'

import type {
  RunIoInputEntry,
  RunIoInputValue,
  RunIoJsonValue,
  RunIoOutputEntry,
} from '@/types'
import { cn } from '@/utils/cn'

interface RunIoValueViewProps {
  value: RunIoInputValue
  onOpenArtifact?: (artifactId: string) => void
  className?: string
}

interface RunIoEntryValueViewProps {
  entry: RunIoInputEntry | RunIoOutputEntry
  direction: 'input' | 'output'
  onOpenArtifact?: (artifactId: string) => void
  className?: string
}

function isProjectedObject(
  value: RunIoJsonValue,
): value is Extract<RunIoJsonValue, { kind: 'object' }> {
  return value !== null
    && typeof value === 'object'
    && !Array.isArray(value)
    && value.kind === 'object'
}

function formatLogicalJson(
  value: RunIoJsonValue,
  pretty: boolean,
  depth = 0,
): string {
  if (value === null) return 'null'
  if (typeof value === 'string') return JSON.stringify(value)
  if (typeof value === 'boolean' || typeof value === 'number') return String(value)
  if (Array.isArray(value)) {
    if (value.length === 0) return '[]'
    if (!pretty) return `[${value.map((item) => formatLogicalJson(item, false)).join(',')}]`
    const padding = '  '.repeat(depth + 1)
    return `[
${value.map((item) => `${padding}${formatLogicalJson(item, true, depth + 1)}`).join(',\n')}
${'  '.repeat(depth)}]`
  }
  if (value.kind === 'integer') return value.decimal
  if (value.fields.length === 0) return '{}'
  if (!pretty) {
    return `{${value.fields
      .map((field) => `${JSON.stringify(field.name)}:${formatLogicalJson(field.value, false)}`)
      .join(',')}}`
  }
  const padding = '  '.repeat(depth + 1)
  return `{
${value.fields
  .map((field) => `${padding}${JSON.stringify(field.name)}: ${formatLogicalJson(field.value, true, depth + 1)}`)
  .join(',\n')}
${'  '.repeat(depth)}}`
}

function isStructuredJson(value: RunIoJsonValue): boolean {
  return Array.isArray(value) || isProjectedObject(value)
}

export function JsonValueView({ value, summary }: { value: RunIoJsonValue; summary?: string }) {
  const [expanded, setExpanded] = useState(false)
  const structured = isStructuredJson(value)
  const compact = summary ?? formatLogicalJson(value, false)

  if (!structured) {
    return (
      <span className="font-mono text-xs text-fg break-all">
        {compact}
      </span>
    )
  }

  return (
    <div className="min-w-0">
      <button
        type="button"
        aria-expanded={expanded}
        aria-label={`${expanded ? 'Collapse' : 'Expand'} ${summary ?? 'JSON value'}`}
        onClick={() => setExpanded((current) => !current)}
        className="flex max-w-full items-center gap-1 rounded text-left font-mono text-xs text-fg outline-none hover:text-athena-300 focus-visible:ring-2 focus-visible:ring-athena-500/40"
      >
        {expanded ? (
          <ChevronDown className="h-3.5 w-3.5 shrink-0" />
        ) : (
          <ChevronRight className="h-3.5 w-3.5 shrink-0" />
        )}
        <span className="min-w-0 truncate">{compact}</span>
      </button>
      {expanded ? (
        <pre className="mt-1 max-h-64 overflow-auto rounded-md border border-line/60 bg-bg px-3 py-2 font-mono text-xs leading-relaxed text-fg">
          {formatLogicalJson(value, true)}
        </pre>
      ) : null}
    </div>
  )
}

function dataLabel(codec: string): string {
  switch (codec) {
    case 'json':
      return 'Stored JSON'
    case 'pickle':
      return 'Python pickle'
    case 'bytes':
      return 'Binary data'
    default:
      return 'Encoded data'
  }
}

function DataValueView({ value }: { value: Extract<RunIoInputValue, { kind: 'data' }> }) {
  return (
    <span className="font-mono text-xs text-fg-muted" title={value.media_type ?? undefined}>
      {dataLabel(value.codec)} · {formatBytes(value.size_bytes, { units: 'iec' })}
    </span>
  )
}

function ArtifactValueView({
  value,
  onOpenArtifact,
}: {
  value: Extract<RunIoInputValue, { kind: 'artifact' }>
  onOpenArtifact?: (artifactId: string) => void
}) {
  const label = value.name ?? 'Artifact'
  const metadata = [value.media_type, value.size_bytes == null ? null : formatBytes(value.size_bytes, { units: 'iec' })]
    .filter((item): item is string => item !== null)
    .join(' · ')

  const content = (
    <>
      <FileText className="h-3.5 w-3.5 shrink-0" />
      <span className="truncate font-mono">{label}</span>
      {metadata ? <span className="shrink-0 text-fg-subtle">· {metadata}</span> : null}
    </>
  )

  if (!onOpenArtifact) {
    return (
      <span className="inline-flex max-w-full items-center gap-1.5 text-xs text-fg-muted">
        {content}
      </span>
    )
  }

  return (
    <button
      type="button"
      onClick={() => onOpenArtifact(value.artifact_id)}
      aria-label={`Open artifact ${label}`}
      className="inline-flex max-w-full items-center gap-1.5 rounded text-left text-xs text-athena-300 outline-none hover:text-athena-200 focus-visible:ring-2 focus-visible:ring-athena-500/40"
    >
      {content}
    </button>
  )
}

function ContainerValueView({
  value,
  onOpenArtifact,
}: {
  value: Extract<RunIoInputValue, { kind: 'list' | 'object' }>
  onOpenArtifact?: (artifactId: string) => void
}) {
  const [expanded, setExpanded] = useState(false)
  const entries = value.kind === 'list'
    ? value.items.map((item, index) => ({ name: String(index), value: item }))
    : value.fields
  const summary = value.kind === 'list'
    ? `[${entries.length} ${entries.length === 1 ? 'item' : 'items'}]`
    : `{${entries.length} ${entries.length === 1 ? 'field' : 'fields'}}`

  return (
    <div className="min-w-0">
      <button
        type="button"
        aria-expanded={expanded}
        aria-label={`${expanded ? 'Collapse' : 'Expand'} ${value.kind} value`}
        onClick={() => setExpanded((current) => !current)}
        className="flex items-center gap-1 rounded font-mono text-xs text-fg outline-none hover:text-athena-300 focus-visible:ring-2 focus-visible:ring-athena-500/40"
      >
        {expanded ? (
          <ChevronDown className="h-3.5 w-3.5" />
        ) : (
          <ChevronRight className="h-3.5 w-3.5" />
        )}
        {summary}
      </button>
      {expanded ? (
        <div className="mt-1 space-y-1 border-l border-line/60 pl-3">
          {entries.map((entry, index) => (
            <div key={`${entry.name}-${index}`} className="flex min-w-0 items-start gap-2">
              <span className="shrink-0 font-mono text-xs text-fg-subtle">{entry.name}</span>
              <RunIoValueView value={entry.value} onOpenArtifact={onOpenArtifact} />
            </div>
          ))}
        </div>
      ) : null}
    </div>
  )
}

export function RunIoValueView({ value, onOpenArtifact, className }: RunIoValueViewProps) {
  let content
  switch (value.kind) {
    case 'json':
      content = <JsonValueView value={value.value} />
      break
    case 'data':
      content = <DataValueView value={value} />
      break
    case 'stored_list':
      content = (
        <span className="font-mono text-xs text-fg-muted">
          List · {value.item_count} {value.item_count === '1' ? 'item' : 'items'}
        </span>
      )
      break
    case 'artifact':
      content = <ArtifactValueView value={value} onOpenArtifact={onOpenArtifact} />
      break
    case 'list':
    case 'object':
      content = <ContainerValueView value={value} onOpenArtifact={onOpenArtifact} />
      break
  }
  return <div className={cn('min-w-0', className)}>{content}</div>
}

export function RunIoEntryValueView({
  entry,
  direction,
  onOpenArtifact,
  className,
}: RunIoEntryValueViewProps) {
  if (entry.state === 'resolved') {
    return (
      <RunIoValueView
        value={entry.value}
        onOpenArtifact={onOpenArtifact}
        className={className}
      />
    )
  }

  const label = entry.state === 'unresolved'
    ? direction === 'output' ? 'Awaiting output' : 'Awaiting resolution'
    : entry.reason === 'not_produced'
      ? 'Not produced'
      : 'Value unavailable'
  return <span className={cn('font-mono text-xs text-fg-subtle', className)}>{label}</span>
}
