import type { GateActionDefinition, GateWakeMode } from '@/types'

const ACTION_LABELS: Record<GateActionDefinition['action'], string> = {
  start: 'Start run',
  resume: 'Resume run',
  pause: 'Pause run',
  hold: 'Hold nodes',
  kill: 'Kill',
  wake: 'Wake agent',
  webhook: 'Webhook',
}

export function gateIsEnabled(budget: number | null): boolean {
  return budget === null || budget > 0
}

export function gateBudgetLabel(budget: number | null): string {
  if (budget === null) return 'Unlimited'
  if (budget === 0) return 'Off'
  return `${budget.toLocaleString()} firing${budget === 1 ? '' : 's'} remaining`
}

export function gateActionLabel(action: Pick<GateActionDefinition, 'action'>): string {
  return ACTION_LABELS[action.action]
}

export function gateWakeModeLabel(mode: GateWakeMode): string {
  switch (mode) {
    case 'exact':
      return 'Linked agent'
    case 'new_once':
      return 'One new agent'
    case 'new_each':
      return 'New agent each wake'
  }
}

export function gateLifecycleLabel(
  activeFromSequence: string,
  retiredFromSequence: string | null,
): string {
  const active = activeFromSequence === '1'
    ? 'Active since run start'
    : `Active since event #${activeFromSequence}`
  return retiredFromSequence === null
    ? active
    : `${active} · Inactive since event #${retiredFromSequence}`
}

export function gateWakeModelLabel(action: GateActionDefinition): string | null {
  if (action.action !== 'wake' || action.action_params.agent_mode === 'exact') {
    return null
  }
  const selector = action.action_params.model_selector
  if (!selector) return 'Default model'
  return `${selector.model_key} · ${selector.connection ?? 'Platform connection'}`
}

export function gateWakeAuthorityLabel(
  action: GateActionDefinition,
  customRoleName?: string | null,
): string | null {
  if (action.action !== 'wake' || action.action_params.agent_mode === 'exact') {
    return null
  }
  const authority = action.action_params.authority
  if (!authority) return null
  if (authority.kind === 'owner') return 'Owner'
  if (authority.role.kind === 'built_in') {
    switch (authority.role.role) {
      case 'admin': return 'Lab Admin'
      case 'editor': return 'Lab Editor'
      case 'viewer': return 'Lab Viewer'
    }
  }
  return customRoleName?.trim() || 'Custom role'
}
