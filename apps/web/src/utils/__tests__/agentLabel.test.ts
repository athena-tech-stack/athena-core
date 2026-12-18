import { describe, expect, it } from 'vitest'

import { projectAgentLabel, resolveAgentLabel } from '../agentLabel'

describe('agentLabel canonical projections', () => {
  it('prefers custom title over starter preview and ordinal', () => {
    expect(
      projectAgentLabel({
        ordinal: 2,
        display_name: 'Inversion triage',
        starter_preview: 'Inspect residual curves',
      }),
    ).toEqual({
      text: 'Inversion triage',
      label: 'Inversion triage',
      preview: 'Inspect residual curves',
      isCustomTitle: true,
      hasPreview: true,
      muted: false,
    })
  })

  it('uses ordinal plus first-line preview for unrenamed started agents', () => {
    expect(
      projectAgentLabel({
        ordinal: 3,
        display_name: 'Agent 3',
        starter_preview: 'Check   loss\nspike',
      }),
    ).toEqual({
      text: 'Check loss spike',
      label: '3. Check loss spike',
      preview: 'Check loss spike',
      isCustomTitle: false,
      hasPreview: true,
      muted: false,
    })
  })

  it('falls back to Agent {ordinal} when unstarted or Empty agent', () => {
    expect(
      projectAgentLabel({
        ordinal: 1,
        display_name: 'Agent 1',
        starter_preview: 'Empty agent',
      }),
    ).toEqual({
      text: 'New Agent',
      label: 'Agent 1',
      preview: null,
      isCustomTitle: false,
      hasPreview: false,
      muted: true,
    })
  })

  it('never falls back to raw UUID prefixes when summary is unavailable', () => {
    expect(resolveAgentLabel(undefined, 'Agent 4')).toBe('Agent 4')
    expect(resolveAgentLabel(undefined, 'Custom title')).toBe('Custom title')
    expect(resolveAgentLabel(undefined, null)).toBe('Agent')
    expect(
      resolveAgentLabel(
        { ordinal: 2, display_name: 'Agent 2', starter_preview: 'Run failed' },
        'Agent 2',
      ),
    ).toBe('2. Run failed')
  })
})
