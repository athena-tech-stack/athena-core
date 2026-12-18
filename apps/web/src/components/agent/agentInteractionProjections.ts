import type { ExactValue, SessionAgentInteraction } from '@/types'
import type { PermissionRequest } from './types'

function controlParameters(value: ExactValue | undefined): Record<string, unknown> | undefined {
  if (
    value === undefined
    || value === null
    || typeof value !== 'object'
    || Array.isArray(value)
    || value instanceof Uint8Array
    || '$athenaValue' in value
  ) {
    return undefined
  }
  return value as Record<string, unknown>
}

export function durablePermission(
  interaction: Extract<SessionAgentInteraction, { kind: 'approval_request' }>,
): PermissionRequest {
  return {
    request_id: interaction.request_id,
    kind: interaction.approval_kind,
    summary: interaction.summary,
    reason: interaction.reason ?? null,
    tool_name: interaction.tool_name ?? null,
    parameters: controlParameters(interaction.parameters),
    command: interaction.command,
    cwd: interaction.cwd ?? null,
    file_changes: interaction.file_changes,
  }
}
