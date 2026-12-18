import { render, screen } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { describe, expect, it, vi } from 'vitest'

import { RunIoEntryValueView, RunIoValueView } from '../RunIoValueView'

describe('RunIoValueView', () => {
  it('renders exact JSON scalars and expands structured JSON', async () => {
    const user = userEvent.setup()
    const { rerender } = render(
      <RunIoValueView
        value={{ kind: 'json', value: { kind: 'integer', decimal: '9007199254740993' } }}
        onOpenArtifact={vi.fn()}
      />,
    )
    expect(screen.getByText('9007199254740993')).toBeInTheDocument()

    rerender(
      <RunIoValueView
        value={{
          kind: 'json',
          value: {
            kind: 'object',
            fields: [
              { name: 'count', value: { kind: 'integer', decimal: '26' } },
              { name: 'ready', value: true },
            ],
          },
        }}
        onOpenArtifact={vi.fn()}
      />,
    )

    const toggle = screen.getByRole('button', { name: 'Expand JSON value' })
    expect(toggle).toHaveTextContent('{"count":26,"ready":true}')
    await user.click(toggle)
    expect(screen.getByRole('button', { name: 'Collapse JSON value' })).toBeInTheDocument()
    expect(screen.getByText(/"count": 26/)).toBeInTheDocument()
  })

  it.each([
    ['json', 'Stored JSON · 2 B'],
    ['pickle', 'Python pickle · 2 KiB'],
    ['bytes', 'Binary data · 3 MiB'],
    ['custom-codec', 'Encoded data · 8 B'],
  ])('uses a safe presentation for the %s codec', (codec, label) => {
    render(
      <RunIoValueView
        value={{
          kind: 'data',
          codec,
          media_type: 'application/octet-stream',
          size_bytes: codec === 'pickle' ? 2048 : codec === 'bytes' ? 3 * 1024 * 1024 : codec === 'json' ? 2 : 8,
        }}
        onOpenArtifact={vi.fn()}
      />,
    )
    expect(screen.getByText(label)).toBeInTheDocument()
    if (codec === 'custom-codec') expect(screen.queryByText(/custom-codec/)).not.toBeInTheDocument()
  })

  it.each(['0', '1', '18446744073709551615'])('renders a stored list count %s exactly', (count) => {
    render(<RunIoValueView value={{ kind: 'stored_list', item_count: count }} />)
    expect(screen.getByText(`List · ${count} ${count === '1' ? 'item' : 'items'}`)).toBeInTheDocument()
    expect(screen.queryByText('Value unavailable')).not.toBeInTheDocument()
  })

  it('opens artifacts through the owning artifact surface', async () => {
    const user = userEvent.setup()
    const onOpenArtifact = vi.fn()
    render(
      <RunIoValueView
        value={{
          kind: 'artifact',
          artifact_id: 'artifact-1',
          name: 'results.json',
          media_type: 'application/json',
          size_bytes: 128,
        }}
        onOpenArtifact={onOpenArtifact}
      />,
    )

    const artifactButton = screen.getByRole('button', { name: 'Open artifact results.json' })
    expect(artifactButton).toHaveClass('text-athena-300')
    await user.click(artifactButton)
    expect(onOpenArtifact).toHaveBeenCalledWith('artifact-1')
  })

  it('expands composite inputs with mixed data and artifacts', async () => {
    const user = userEvent.setup()
    render(
      <RunIoValueView
        value={{
          kind: 'object',
          fields: [
            { name: 'score', value: { kind: 'json', value: 0.98 } },
            {
              name: 'archive',
              value: {
                kind: 'artifact',
                artifact_id: 'artifact-2',
                name: 'archive.zip',
                media_type: 'application/zip',
                size_bytes: 4096,
              },
            },
          ],
        }}
        onOpenArtifact={vi.fn()}
      />,
    )

    await user.click(screen.getByRole('button', { name: 'Expand object value' }))
    expect(screen.getByText('0.98')).toBeInTheDocument()
    expect(screen.getByRole('button', { name: 'Open artifact archive.zip' })).toBeInTheDocument()
  })

  it('renders explicit unresolved and unavailable entry states', () => {
    const onOpenArtifact = vi.fn()
    const { rerender } = render(
      <RunIoEntryValueView
        entry={{ name: 'input', state: 'unresolved' }}
        direction="input"
        onOpenArtifact={onOpenArtifact}
      />,
    )
    expect(screen.getByText('Awaiting resolution')).toBeInTheDocument()

    rerender(
      <RunIoEntryValueView
        direction="output"
        entry={{ name: 'output', state: 'unresolved' }}
        onOpenArtifact={onOpenArtifact}
      />,
    )
    expect(screen.getByText('Awaiting output')).toBeInTheDocument()

    rerender(
      <RunIoEntryValueView
        entry={{ name: 'output', state: 'unavailable', reason: 'not_produced' }}
        direction="output"
        onOpenArtifact={onOpenArtifact}
      />,
    )
    expect(screen.getByText('Not produced')).toBeInTheDocument()

    rerender(
      <RunIoEntryValueView
        entry={{ name: 'output', state: 'unavailable', reason: 'deleted' }}
        direction="output"
        onOpenArtifact={onOpenArtifact}
      />,
    )
    expect(screen.getByText('Value unavailable')).toBeInTheDocument()
  })
})
