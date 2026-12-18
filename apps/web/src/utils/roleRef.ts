import type { DialogSelectOption } from '@/components/ui/DialogSelect'
import type {
  BuiltInLabRoleName,
  CustomLabRoleRecord,
  CustomTeamRoleRecord,
  LabRoleRef,
  TeamRole,
  TeamRoleRef,
} from '@/types'

export function encodeLabRoleRef(role: LabRoleRef | null): string {
  if (!role) return 'private'
  return role.kind === 'built_in' ? `built_in:${role.role}` : `custom:${role.role_id}`
}

export function decodeLabRoleRef(value: string): LabRoleRef | null {
  if (value === 'private') return null
  const [kind, id] = value.split(':')
  if (kind === 'built_in') {
    return { kind: 'built_in', role: id as BuiltInLabRoleName }
  }
  return { kind: 'custom', role_id: id }
}

export function encodeTeamRoleRef(role: TeamRoleRef): string {
  return role.kind === 'built_in' ? `built_in:${role.role}` : `custom:${role.role_id}`
}

export function decodeTeamRoleRef(value: string): TeamRoleRef {
  const [kind, id] = value.split(':')
  if (kind === 'custom') {
    return { kind: 'custom', role_id: id }
  }
  return { kind: 'built_in', role: id as TeamRole }
}

export function buildLabRoleOptions(
  customRoles: CustomLabRoleRecord[],
  includePrivate = false,
): DialogSelectOption[] {
  const options: DialogSelectOption[] = []
  if (includePrivate) {
    options.push({ value: 'private', label: 'Private' })
  }
  options.push(
    { value: 'built_in:viewer', label: 'Viewer' },
    { value: 'built_in:editor', label: 'Editor' },
    { value: 'built_in:admin', label: 'Admin' },
  )
  for (const role of customRoles) {
    options.push({ value: `custom:${role.id}`, label: `${role.name} (custom)` })
  }
  return options
}

export function buildTeamRoleOptions(
  customRoles: CustomTeamRoleRecord[],
): DialogSelectOption[] {
  const options: DialogSelectOption[] = [
    { value: 'built_in:member', label: 'Member' },
    { value: 'built_in:admin', label: 'Admin' },
  ]
  for (const role of customRoles) {
    options.push({ value: `custom:${role.id}`, label: `${role.name} (custom)` })
  }
  return options
}
