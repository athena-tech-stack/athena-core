import { useState, useCallback, useMemo } from 'react'
import { ChevronRight, ChevronDown, MoreHorizontal } from 'lucide-react'

import PanelDetailRow from './PanelDetailRow'

interface ConfigValueProps {
  name: string
  value: unknown
  depth: number
  defaultExpanded?: boolean
}

function ConfigLabel({ name }: { name: string }) {
  return <span className="block truncate" title={name}>{name}</span>
}

// Limits for display
const MAX_STRING_LENGTH = 50
const MAX_ARRAY_PREVIEW = 5
const MAX_DEPTH = 4

function getTypeBadge(value: unknown): string {
  if (value === null) return 'null'
  if (Array.isArray(value)) return `[${value.length}]`
  if (typeof value === 'object') {
    const keys = Object.keys(value as object)
    return `{${keys.length}}`
  }
  return typeof value
}

function getValueColor(value: unknown): string {
  if (value === null) return 'text-fg-subtle/50'
  if (typeof value === 'boolean') return 'text-purple-400'
  if (typeof value === 'number') return 'text-blue-400'
  if (typeof value === 'string') return 'text-green-400'
  return 'text-fg-muted'
}

// Format a value for compact display
function formatCompactValue(value: unknown): string {
  if (value === null) return 'null'
  if (typeof value === 'boolean') return value ? 'true' : 'false'
  if (typeof value === 'number') {
    // Format numbers nicely (scientific notation for very large/small)
    if (Math.abs(value) > 1e6 || (Math.abs(value) < 1e-4 && value !== 0)) {
      return value.toExponential(2)
    }
    return String(value)
  }
  if (typeof value === 'string') {
    if (value.length > MAX_STRING_LENGTH) {
      return `"${value.slice(0, MAX_STRING_LENGTH)}…"`
    }
    return `"${value}"`
  }
  if (Array.isArray(value)) {
    if (value.length === 0) return '[]'
    if (value.length <= 3 && value.every(v => typeof v !== 'object')) {
      return `[${value.map(v => formatCompactValue(v)).join(', ')}]`
    }
    return `[${value.length} items]`
  }
  if (typeof value === 'object') {
    const keys = Object.keys(value as object)
    if (keys.length === 0) return '{}'
    return `{${keys.length} keys}`
  }
  return String(value)
}

export default function ConfigValue({
  name,
  value,
  depth,
  defaultExpanded = false,
}: ConfigValueProps) {
  const [isExpanded, setIsExpanded] = useState(defaultExpanded)
  const [showAll, setShowAll] = useState(false)
  const isObject = typeof value === 'object' && value !== null
  const isArray = Array.isArray(value)

  const atMaxDepth = depth >= MAX_DEPTH

  const handleToggle = useCallback(() => {
    if (isObject) {
      setIsExpanded((prev) => !prev)
    }
  }, [isObject])

  // Format display value with constraints (must be called before early returns)
  const displayValue = useMemo(() => {
    if (value === null) return 'null'
    if (typeof value === 'boolean') return value ? 'true' : 'false'
    if (typeof value === 'number') {
      // Format large/small numbers nicely
      if (Math.abs(value) > 1e6 || (Math.abs(value) < 1e-4 && value !== 0)) {
        return value.toExponential(3)
      }
      // Limit decimal places for readability
      if (!Number.isInteger(value)) {
        return value.toFixed(6).replace(/\.?0+$/, '')
      }
      return String(value)
    }
    if (typeof value === 'string') {
      if (value.length > MAX_STRING_LENGTH) {
        return `${value.slice(0, MAX_STRING_LENGTH)}…`
      }
      return value
    }
    return String(value)
  }, [value])

  const fullValue = String(value)
  const isTruncated = typeof value === 'string' && value.length > MAX_STRING_LENGTH

  if (value === null) {
    return (
      <PanelDetailRow label={<ConfigLabel name={name} />} labelIndent={depth} align="center">
        <span className="text-xs font-mono text-fg-subtle/50 bg-bg-tertiary/30 px-2 py-0.5 rounded">
          null
        </span>
      </PanelDetailRow>
    )
  }

  // Render arrays as a compact preview with the full JSON in the tooltip.
  if (isArray) {
    return (
      <PanelDetailRow label={<ConfigLabel name={name} />} labelIndent={depth} align="center">
        <span
          className="block max-w-full truncate font-mono text-sm text-blue-400"
          title={JSON.stringify(value)}
        >
          {formatCompactValue(value)}
        </span>
      </PanelDetailRow>
    )
  }

  // Render objects (collapsible)
  if (isObject) {
    const allEntries = Object.entries(value as Record<string, unknown>)

    // Limit displayed entries for large objects
    const hasMore = allEntries.length > MAX_ARRAY_PREVIEW
    const entries = showAll ? allEntries : allEntries.slice(0, MAX_ARRAY_PREVIEW)
    const hiddenCount = allEntries.length - MAX_ARRAY_PREVIEW

    // If at max depth, show compact representation instead of expanding
    if (atMaxDepth) {
      return (
        <PanelDetailRow label={<ConfigLabel name={name} />} labelIndent={depth} align="center">
          <span className="block max-w-full truncate font-mono text-xs text-fg-subtle" title={formatCompactValue(value)}>
            {formatCompactValue(value)}
          </span>
        </PanelDetailRow>
      )
    }

    return (
      <div>
        {/* Header row */}
        <PanelDetailRow
          align="center"
          labelIndent={depth}
          onClick={handleToggle}
          label={(
            <div className="flex w-full min-w-0 items-center gap-2">
              {isExpanded ? (
                <ChevronDown className="w-3 h-3 text-athena-500 flex-shrink-0" />
              ) : (
                <ChevronRight className="w-3 h-3 text-fg-subtle group-hover:text-fg-muted flex-shrink-0" />
              )}
              <span
                className={`min-w-0 flex-1 truncate text-xs ${isExpanded ? 'text-athena-400' : 'text-fg-muted'}`}
                title={name}
              >
                {name}
              </span>
            </div>
          )}
        >
          <span className="text-xs font-mono text-fg-subtle/50 bg-bg-tertiary/30 px-2 py-0.5 rounded">
            {getTypeBadge(value)}
          </span>
        </PanelDetailRow>

        {/* Nested content */}
        {isExpanded && allEntries.length > 0 && (
          <div>
            {entries.map(([key, val]) => (
              <ConfigValue
                key={key}
                name={key}
                value={val}
                depth={depth + 1}
                defaultExpanded={false}
              />
            ))}
            {/* Show more button for large collections */}
            {hasMore && !showAll && (
              <button
                onClick={(e) => {
                  e.stopPropagation()
                  setShowAll(true)
                }}
                className="flex items-center gap-1.5 py-1.5 text-xs text-fg-subtle hover:text-athena-400 transition-colors"
                style={{ marginLeft: `${(depth + 1) * 0.75}rem` }}
              >
                <MoreHorizontal className="w-3 h-3" />
                <span>Show {hiddenCount} more</span>
              </button>
            )}
          </div>
        )}

        {/* Empty state */}
        {isExpanded && allEntries.length === 0 && (
          <div style={{ paddingLeft: `${(depth + 1) * 0.75}rem` }}>
            <span className="text-xs text-fg-subtle/40 italic py-1.5 block">
              Empty object
            </span>
          </div>
        )}
      </div>
    )
  }

  // Render primitive values
  return (
    <PanelDetailRow
      align="center"
      labelIndent={depth}
      label={<ConfigLabel name={name} />}
    >
      <span
        className={`block max-w-full truncate font-mono text-sm ${getValueColor(value)}`}
        title={isTruncated ? fullValue : undefined}
      >
        {displayValue}
      </span>
    </PanelDetailRow>
  )
}
