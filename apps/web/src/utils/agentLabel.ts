export const EMPTY_AGENT_PREVIEW = 'Empty agent'

export interface AgentLabelInput {
  ordinal?: number | null
  display_name?: string | null
  starter_preview?: string | null
}

export interface AgentLabelProjection {
  /** Primary display text for list rows: custom title, first-message preview, or "New Agent". */
  text: string
  /** Canonical single-line label for chips, tabs, and pickers: custom title -> "{ordinal}. {preview}" -> "Agent {ordinal}" -> "Agent". */
  label: string
  /** Normalized first-message preview when present and non-placeholder, otherwise null. */
  preview: string | null
  /** True when the agent has an explicit custom title (e.g. via /rename). */
  isCustomTitle: boolean
  /** True when the agent has a non-empty first-message preview. */
  hasPreview: boolean
  /** True when the agent has neither a custom title nor a first-message preview. */
  muted: boolean
}

function normalizeAgentPreview(starterPreview?: string | null): string | null {
  const normalized = starterPreview?.replace(/\s+/g, ' ').trim() ?? ''
  if (!normalized || normalized === EMPTY_AGENT_PREVIEW) return null
  return normalized
}

export function projectAgentLabel(agent: AgentLabelInput): AgentLabelProjection {
  const ordinal = typeof agent.ordinal === 'number' && Number.isFinite(agent.ordinal) ? agent.ordinal : null
  const defaultName = ordinal !== null ? `Agent ${ordinal}` : 'Agent'
  const rawDisplayName = agent.display_name?.trim() ?? ''
  const displayName = rawDisplayName || defaultName
  const isCustomTitle =
    Boolean(rawDisplayName) &&
    (ordinal !== null ? rawDisplayName !== `Agent ${ordinal}` : rawDisplayName !== 'Agent')
  const preview = normalizeAgentPreview(agent.starter_preview)

  if (isCustomTitle) {
    return {
      text: displayName,
      label: displayName,
      preview,
      isCustomTitle: true,
      hasPreview: preview !== null,
      muted: false,
    }
  }

  if (preview !== null) {
    return {
      text: preview,
      label: ordinal !== null ? `${ordinal}. ${preview}` : preview,
      preview,
      isCustomTitle: false,
      hasPreview: true,
      muted: false,
    }
  }

  return {
    text: 'New Agent',
    label: displayName,
    preview: null,
    isCustomTitle: false,
    hasPreview: false,
    muted: true,
  }
}

export function resolveAgentLabel(
  summary?: AgentLabelInput | null,
  fallbackLabel?: string | null,
): string {
  if (summary) {
    return projectAgentLabel(summary).label
  }
  const fallback = fallbackLabel?.trim()
  return fallback || 'Agent'
}
