import { pickerOptions } from '../modelPicker'
import { render, screen } from '@testing-library/react'
import { describe, expect, it, vi } from 'vitest'

import ModelSelectorDropdown from '../ModelSelectorDropdown'
import type { LabModelRoute } from '@/types'

function makeModel(overrides: Partial<LabModelRoute> = {}): LabModelRoute {
  return {
    id: 'route-claude-sonnet',
    model: {
      id: 'claude-sonnet',
      name: 'claude-sonnet',
      label: 'Claude Sonnet',
      description: 'Fast research model',
    },
    connection: {
      id: 'connection-anthropic',
      name: 'Athena Anthropic',
      scope: 'installation',
    },
    display_label: 'Claude Sonnet — Athena Anthropic',
    selectable: true,
    thinking_options: [],
    unavailable_reason: null,
    ...overrides,
  }
}

describe('ModelSelectorDropdown', () => {
  it('uses server-owned short labels for incomplete model configuration', () => {
    render(
      <ModelSelectorDropdown
        options={pickerOptions([
          makeModel({
            selectable: false,
            unavailable_reason: {
              code: 'credential_missing',
              detail: 'The installation connection has no usable credential.',
              short_label: 'Credential missing',
              required_action: 'contact_installation_admin',
            },
          }),
        ], {kind:'model'}, null)}
        selectedIndex={0}
        onSelect={vi.fn()}
      />,
    )

    expect(screen.getByText('Credential missing')).toBeInTheDocument()
    expect(screen.getByTitle('The installation connection has no usable credential.')).toBeInTheDocument()
  })

  it('uses a generic label when the server omits a short label', () => {
    render(
      <ModelSelectorDropdown
        options={pickerOptions([
          makeModel({
            selectable: false,
            unavailable_reason: {
              code: 'connection_invalid',
              detail: 'The connection endpoint is invalid.',
              short_label: '',
              required_action: null,
            },
          }),
        ], {kind:'model'}, null)}
        selectedIndex={0}
        onSelect={vi.fn()}
      />,
    )

    expect(screen.getByText('Unavailable')).toBeInTheDocument()
  })
})
