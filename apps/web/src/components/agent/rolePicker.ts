import type { AgentAuthority, AssignableLabRolesResponse, LabRoleRef } from '@/types'
import { encodeLabRoleRef } from '@/utils/roleRef'
import type { CommandOption } from './CommandOptionDropdown'

export function roleOptionValue(role: LabRoleRef) {
  return encodeLabRoleRef(role)
}

export function agentRoleOptions(
  catalog: AssignableLabRolesResponse | undefined,
  authority: AgentAuthority | undefined,
  newAgent: boolean,
): CommandOption[] {
  const current = authority?.kind === 'lab_role' ? roleOptionValue(authority.role) : authority?.kind
  const isOwner = current === 'owner' || (newAgent && current === undefined)
  const callerRoleValue = catalog?.caller_role ? roleOptionValue(catalog.caller_role) : undefined
  const options: CommandOption[] = []

  for (const option of catalog?.roles ?? []) {
    const value = roleOptionValue(option.role)
    const isCallerRole = value === callerRoleValue
    const isCurrent = value === current || (isOwner && isCallerRole)
    if (option.assignable || isCurrent) {
      options.push({
        value: isCallerRole ? 'owner' : value,
        label: option.name,
        description: `${option.action_count} permissions`,
        current: isCurrent,
      })
    }
  }

  if (options.length === 0) {
    options.push({
      value: 'owner',
      label: catalog?.caller_role_name ?? 'Current role',
      description: 'Uses your current lab role',
      current: isOwner,
    })
  }

  return options
}
