import { expect, it } from 'vitest'
import type { AgentAuthority, AssignableLabRolesResponse, LabRoleRef } from '@/types'
import { agentRoleOptions } from '../rolePicker'

const admin: LabRoleRef = { kind: 'built_in', role: 'admin' }
const member: LabRoleRef = { kind: 'built_in', role: 'member' }
const custom: LabRoleRef = { kind: 'custom', role_id: 'auditor' }
const catalog: AssignableLabRolesResponse = {
  caller_role: admin, caller_role_name: 'admin',
  roles: [
    { role: admin, name: 'admin', action_count: 40, assignable: true },
    { role: member, name: 'member', action_count: 20, assignable: true },
    { role: custom, name: 'Auditor', action_count: 5, assignable: false },
  ],
}

it('marks the saved selection independently of the caller role and keyboard highlight', () => {
  const ticks = (authority?: AgentAuthority, newAgent = false) =>
    agentRoleOptions(catalog, authority, newAgent).filter((option) => option.current).map((option) => option.value)
  expect(ticks(undefined)).toEqual([])
  expect(ticks(undefined, true)).toEqual(['owner'])
  expect(ticks({ kind: 'owner' })).toEqual(['owner'])
  expect(ticks({ kind: 'lab_role', role: admin })).toEqual(['owner'])
  expect(ticks({ kind: 'lab_role', role: member })).toEqual(['built_in:member'])
  expect(ticks({ kind: 'lab_role', role: custom })).toEqual(['custom:auditor'])
})
