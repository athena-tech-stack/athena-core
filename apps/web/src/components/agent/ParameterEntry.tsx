import { useState } from 'react'
import { ChevronRight, ChevronDown } from 'lucide-react'

function isLargeValue(value: unknown): boolean {
  if (value === null || value === undefined) return false
  if (typeof value === 'object') {
    const keys = Array.isArray(value) ? value.length : Object.keys(value).length
    if (keys >= 5) return true
    const json = JSON.stringify(value)
    return json.length > 200
  }
  return false
}

function getValueSummary(value: unknown): string {
  if (Array.isArray(value)) return `[${value.length} items]`
  if (typeof value === 'object' && value !== null) return `{${Object.keys(value).length} keys}`
  return String(value)
}

export default function ParameterEntry({ name, value }: { name: string; value: unknown }) {
  const large = isLargeValue(value)
  const isObject = typeof value === 'object' && value !== null
  const [expanded, setExpanded] = useState(isObject && !large)

  if (!isObject) {
    return (
      <div className="flex items-baseline justify-between gap-4 py-1">
        <span className="text-fg-muted text-xs shrink-0">{name}</span>
        <code className="text-xs text-fg font-mono truncate text-right">{String(value)}</code>
      </div>
    )
  }

  return (
    <div className="py-1">
      <button
        onClick={() => setExpanded(!expanded)}
        className="flex items-center gap-1 w-full text-left group"
      >
        {expanded
          ? <ChevronDown size={12} className="text-fg-muted shrink-0" />
          : <ChevronRight size={12} className="text-fg-muted shrink-0" />
        }
        <span className="text-fg-muted text-xs">{name}</span>
        {!expanded && (
          <span className="text-xs text-fg-muted/60 font-mono ml-auto">{getValueSummary(value)}</span>
        )}
      </button>
      {expanded && (
        <pre className="text-xs text-fg font-mono mt-1 ml-4 overflow-auto max-h-48 whitespace-pre-wrap break-all">
          {JSON.stringify(value, null, 2)}
        </pre>
      )}
    </div>
  )
}
