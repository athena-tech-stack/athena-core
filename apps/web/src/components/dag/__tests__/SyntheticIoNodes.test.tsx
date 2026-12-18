import { render, screen } from '@testing-library/react'
import { describe, expect, it, vi } from 'vitest'
import InputsNode from '../InputsNode'
import OutputsNode from '../OutputsNode'

vi.mock('@xyflow/react', () => ({
  Handle: ({ type }: { type: string }) => <span data-testid={`${type}-handle`} />,
  Position: { Bottom: 'bottom', Top: 'top' },
}))

describe('synthetic workflow IO nodes', () => {
  it('renders compact run values and bounds visible input rows', () => {
    render(<InputsNode {...({
      data: {
        mode: 'run',
        inputs: [
          { name: 'json', hasValue: true, value: { kind: 'json', value: 'ready' } },
          { name: 'pickle', hasValue: true, value: { kind: 'data', codec: 'pickle' } },
          { name: 'binary', hasValue: true, value: { kind: 'data', codec: 'bytes' } },
          { name: 'artifact', hasValue: true, value: { kind: 'artifact', name: 'report.json' } },
          { name: 'list', hasValue: true, value: { kind: 'list', items: [{ kind: 'json', value: 1 }] } },
          { name: 'object', hasValue: true, value: { kind: 'object', fields: [{ name: 'score', value: { kind: 'json', value: 1 } }] } },
          { name: 'hidden', hasValue: false },
        ],
      },
    } as never)} />)

    expect(screen.getByText('"ready"')).toBeInTheDocument()
    expect(screen.getByText('Python pickle')).toBeInTheDocument()
    expect(screen.getByText('Binary data')).toBeInTheDocument()
    expect(screen.getByText('report.json')).toBeInTheDocument()
    expect(screen.getByText('[1 item]')).toBeInTheDocument()
    expect(screen.getByText('{1 field}')).toBeInTheDocument()
    expect(screen.queryByText('hidden')).not.toBeInTheDocument()
    expect(screen.getByText('+1 more')).toBeInTheDocument()
    expect(screen.getByTestId('source-handle')).toBeInTheDocument()
  })

  it('shows stored collection inputs without losing the exact count', () => {
    render(<InputsNode {...({
      data: {
        mode: 'run',
        inputs: [{ name: 'items', hasValue: true, value: {
          kind: 'stored_list', item_count: '18446744073709551615',
        } }],
      },
    } as never)} />)
    expect(screen.getByTitle('items: List · 18446744073709551615 items')).toBeInTheDocument()
  })

  it('renders build types, required inputs, truncation, and missing defaults', () => {
    render(<InputsNode {...({
      data: {
        mode: 'build',
        inputs: [
          { name: 'required', type: 'A very long declared workflow input type', required: true },
          { name: 'optional', type: null },
        ],
      },
    } as never)} />)

    expect(screen.getByTitle('Required')).toHaveTextContent('*')
    expect(screen.getByText('A very long declared wo…')).toBeInTheDocument()
    expect(screen.getByText('Any')).toBeInTheDocument()
  })

  it('renders output names and summarizes overflow', () => {
    render(<OutputsNode {...({
      data: {
        mode: 'run',
        outputs: ['one', 'two', 'three', 'four', 'five', 'six', 'seven', 'eight'],
      },
    } as never)} />)

    expect(screen.getByText('one').closest('[title]')).toHaveAttribute('title', 'one')
    expect(screen.getByText('six')).toBeInTheDocument()
    expect(screen.queryByText('seven')).not.toBeInTheDocument()
    expect(screen.getByText('+2 more')).toBeInTheDocument()
    expect(screen.getByTestId('target-handle')).toBeInTheDocument()
  })
})
