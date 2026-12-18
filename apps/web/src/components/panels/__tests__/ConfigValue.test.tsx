import { render, screen } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { describe, expect, it } from 'vitest'

import ConfigValue from '../ConfigValue'

function renderValue(overrides: Partial<React.ComponentProps<typeof ConfigValue>> = {}) {
  const props: React.ComponentProps<typeof ConfigValue> = {
    name: 'value',
    value: 'text',
    depth: 0,
    ...overrides,
  }
  return render(<ConfigValue {...props} />)
}

describe('ConfigValue', () => {
  it('formats primitive values without hiding their exact full value', () => {
    const { rerender } = renderValue({ value: null })
    expect(screen.getByText('null')).toBeInTheDocument()
    expect(screen.getByText('value').closest('dt')).toBeInTheDocument()
    expect(screen.getByText('null').closest('dd')).toBeInTheDocument()

    rerender(<ConfigValue name="value" value={true} depth={0} />)
    expect(screen.getByText('true')).toHaveClass('text-purple-400')

    rerender(<ConfigValue name="value" value={2_000_000} depth={0} />)
    expect(screen.getByText('2.000e+6')).toHaveClass('text-blue-400')

    rerender(<ConfigValue name="value" value={0.000001} depth={0} />)
    expect(screen.getByText('1.000e-6')).toBeInTheDocument()

    rerender(<ConfigValue name="value" value={1.230000} depth={0} />)
    expect(screen.getByText('1.23')).toBeInTheDocument()

    const longValue = 'x'.repeat(60)
    rerender(<ConfigValue name="value" value={longValue} depth={0} />)
    const truncated = screen.getByText(`${'x'.repeat(50)}…`)
    expect(truncated).toHaveAttribute('title', longValue)
  })

  it('summarizes arrays and preserves their full JSON in tooltips', () => {
    const { rerender } = renderValue({ value: [1, 2] })
    expect(screen.getByText('[1, 2]')).toHaveAttribute('title', '[1,2]')

    rerender(<ConfigValue name="value" value={[]} depth={0} />)
    expect(screen.getByText('[]')).toBeInTheDocument()
    rerender(<ConfigValue name="value" value={[1, true, 'x']} depth={0} />)
    expect(screen.getByText('[1, true, "x"]')).toBeInTheDocument()
    rerender(<ConfigValue name="value" value={[1, 2, 3, 4]} depth={0} />)
    expect(screen.getByText('[4 items]')).toBeInTheDocument()
  })

  it('expands nested objects, reveals large collections, and bounds recursion depth', async () => {
    const user = userEvent.setup()
    const value = { a: 1, b: 2, c: 3, d: 4, e: 5, f: 6 }
    const { rerender } = renderValue({ value })
    expect(screen.getByText('{6}')).toBeInTheDocument()
    await user.click(screen.getByText('value'))
    expect(screen.getByText('Show 1 more')).toBeInTheDocument()
    expect(screen.queryByText('f')).not.toBeInTheDocument()
    await user.click(screen.getByRole('button', { name: 'Show 1 more' }))
    expect(screen.getByText('f')).toBeInTheDocument()

    rerender(<ConfigValue name="empty" value={{}} depth={0} defaultExpanded />)
    expect(screen.getByText('Empty object')).toBeInTheDocument()

    rerender(<ConfigValue name="deep" value={{ nested: 1 }} depth={4} />)
    expect(screen.getByText('{1 keys}')).toHaveAttribute('title', '{1 keys}')
  })

  it('keeps nested values on the shared value column and indents only their labels', async () => {
    const user = userEvent.setup()
    renderValue({
      name: 'defaults',
      value: { receiver_depth_range: [0, 1] },
    })

    await user.click(screen.getByText('defaults'))
    const rootRow = screen.getByText('defaults').closest('[role="button"]')
    const nestedLabel = screen.getByText('receiver_depth_range').closest('dt')
    const nestedRow = nestedLabel?.parentElement

    expect(rootRow).toHaveClass('grid-cols-[7rem_minmax(0,1fr)]')
    expect(nestedRow).toHaveClass('grid-cols-[7rem_minmax(0,1fr)]')
    expect(nestedLabel).toHaveStyle({ paddingLeft: '0.75rem' })
    expect(screen.getByText('receiver_depth_range')).toHaveAttribute('title', 'receiver_depth_range')
  })

})
