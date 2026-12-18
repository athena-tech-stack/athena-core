import { render, screen, within } from '@testing-library/react'
import userEvent from '@testing-library/user-event'

import fixture from '../../../../../../packages/athena-core-control/tests/fixtures/gate_predicate_display.json'
import references from '../../../../../../packages/athena-core-control/tests/fixtures/gate_predicate_references_display.json'
import { PredicateTree } from '@/components/gates/PredicateTree'
import type { GatePredicateDisplayNode } from '@/types'

describe('PredicateTree', () => {
  it('renders the server-owned display tree without interpreting predicates', () => {
    render(<PredicateTree node={fixture.display as GatePredicateDisplayNode} />)

    const expectedText = [
      'OR',
      'prep',
      'succeeded',
      'NOT',
      '.*',
      'loss > 1.0',
    ]
    for (const text of expectedText) {
      expect(screen.getByText(text)).toBeInTheDocument()
    }
    expect(screen.queryByText('attempt_status:')).not.toBeInTheDocument()
    expect(screen.queryByText('metric_threshold:')).not.toBeInTheDocument()
    expect(screen.getByText('prep').tagName).toBe('CODE')
    expect(screen.getByText('.*').tagName).toBe('CODE')
  })

  it('shows full gate and block identities in visible hover tooltips', async () => {
    const user = userEvent.setup()
    render(<PredicateTree node={references.display as GatePredicateDisplayNode} gates={references.gates} />)

    const gate = references.gates[0]
    expect(screen.queryByText(gate.id)).not.toBeInTheDocument()
    expect(screen.queryByText(references.display.children[1].label)).not.toBeInTheDocument()
    expect(screen.getByText('AND')).toBeInTheDocument()
    expect(screen.getByText('gate_ref')).toBeInTheDocument()
    expect(screen.getByText('loss < 0.1')).toBeInTheDocument()

    const gateTarget = screen.getByRole('button', { name: gate.name })
    await user.hover(gateTarget)
    expect(screen.getByRole('tooltip')).toHaveTextContent(gate.id)
    expect(gateTarget).toHaveAccessibleDescription(`${gate.name} Gate ID ${gate.id}`)
    await user.unhover(gateTarget)
    expect(screen.queryByRole('tooltip')).not.toBeInTheDocument()

    const blockTarget = screen.getByRole('button', { name: 'inversion' })
    await user.hover(blockTarget)
    const tooltip = screen.getByRole('tooltip')
    expect(tooltip).toBeVisible()
    expect(within(tooltip).getByText('Repository')).toBeInTheDocument()
    expect(within(tooltip).getByText('github.com/athena-tech-stack/TL-FWPI.jl')).toBeVisible()
    expect(within(tooltip).getByText('Block')).toBeInTheDocument()
    expect(within(tooltip).getByText('athenalabs/blocks/workflow.py:inversion')).toBeVisible()
    await user.unhover(blockTarget)
    expect(screen.queryByRole('tooltip')).not.toBeInTheDocument()
  })

  it('selects a referenced gate on click while preserving hover details', async () => {
    const onSelectGate = vi.fn()
    const user = userEvent.setup()
    render(<PredicateTree node={references.display as GatePredicateDisplayNode} gates={references.gates} onSelectGate={onSelectGate} />)
    await user.click(screen.getByRole('button', { name: references.gates[0].name }))
    expect(onSelectGate).toHaveBeenCalledWith(references.gates[0].id)
  })

  it('exposes unresolved identities on keyboard focus and dismisses them with Escape', async () => {
    const user = userEvent.setup()
    render(<PredicateTree node={references.display as GatePredicateDisplayNode} />)

    const id = references.gates[0].id
    const target = screen.getByRole('button', { name: id.slice(0, 8) })
    expect(screen.queryByText(id)).not.toBeInTheDocument()
    await user.tab()
    expect(target).toHaveFocus()
    expect(screen.getByRole('tooltip')).toHaveTextContent(id)
    await user.keyboard('{Escape}')
    expect(screen.queryByRole('tooltip')).not.toBeInTheDocument()
    expect(target).toHaveFocus()
    await user.tab()
    expect(screen.getByRole('tooltip')).toHaveTextContent('github.com/athena-tech-stack/TL-FWPI.jl')
  })
})
