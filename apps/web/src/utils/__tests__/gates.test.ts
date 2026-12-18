import { describe, expect, it } from 'vitest'

import {
  gateActionLabel,
  gateBudgetLabel,
  gateIsEnabled,
  gateLifecycleLabel,
  gateWakeAuthorityLabel,
  gateWakeModelLabel,
  gateWakeModeLabel,
} from '../gates'

describe('gate projections', () => {
  it('treats unlimited and positive budgets as on', () => {
    expect(gateIsEnabled(null)).toBe(true)
    expect(gateIsEnabled(3)).toBe(true)
    expect(gateIsEnabled(0)).toBe(false)
  })

  it('formats finite and unlimited budgets distinctly', () => {
    expect(gateBudgetLabel(null)).toBe('Unlimited')
    expect(gateBudgetLabel(0)).toBe('Off')
    expect(gateBudgetLabel(1)).toBe('1 firing remaining')
    expect(gateBudgetLabel(12)).toBe('12 firings remaining')
  })

  it('projects action labels from the canonical action array', () => {
    const pause = { action: 'pause', action_params: {} } as const
    const wake = {
      action: 'wake',
      action_params: {
        context: 'Inspect the run.',
        agent_mode: 'new_each',
        agent_id: null,
      },
    } as const

    expect(gateActionLabel(pause)).toBe('Pause run')
    expect(gateWakeModeLabel('exact')).toBe('Linked agent')
    expect(gateWakeModeLabel('new_each')).toBe('New agent each wake')
    expect(gateWakeModelLabel(wake)).toBe('Default model')
    expect(gateWakeModelLabel({
      ...wake,
      action_params: {
        ...wake.action_params,
        model_selector: {
          model_key: 'gemini-3.6-flash',
          connection: 'Google AI',
        },
      },
    })).toBe('gemini-3.6-flash · Google AI')
    expect(gateWakeAuthorityLabel(wake)).toBeNull()
    expect(gateWakeAuthorityLabel({
      ...wake,
      action_params: {
        ...wake.action_params,
        authority: { kind: 'owner' },
      },
    })).toBe('Owner')
    expect(gateWakeAuthorityLabel({
      ...wake,
      action_params: {
        ...wake.action_params,
        authority: { kind: 'lab_role', role: { kind: 'built_in', role: 'viewer' } },
      },
    })).toBe('Lab Viewer')
    expect(gateWakeAuthorityLabel({
      ...wake,
      action_params: {
        ...wake.action_params,
        authority: {
          kind: 'lab_role',
          role: { kind: 'custom', role_id: '11111111-2222-3333-4444-555555555555' },
        },
      },
    })).toBe('Custom role')
    expect(gateWakeAuthorityLabel({
      ...wake,
      action_params: {
        ...wake.action_params,
        authority: {
          kind: 'lab_role',
          role: { kind: 'custom', role_id: '11111111-2222-3333-4444-555555555555' },
        },
      },
    }, 'Gate Reviewer')).toBe('Gate Reviewer')
  })

  it('humanizes lifecycle audit boundaries', () => {
    expect(gateLifecycleLabel('1', null)).toBe('Active since run start')
    expect(gateLifecycleLabel('8', '12')).toBe(
      'Active since event #8 · Inactive since event #12',
    )
  })
})
