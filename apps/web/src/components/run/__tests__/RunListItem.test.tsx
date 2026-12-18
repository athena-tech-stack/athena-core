import { render, screen } from '@testing-library/react'
import { MemoryRouter } from 'react-router-dom'
import { describe, expect, it } from 'vitest'

import { RunListItem } from '../RunListItem'

function renderItem(runName: string | null) {
  return render(
    <MemoryRouter>
      <RunListItem
        to="/app/labs/lab-1?tab=runsView&runId=run-1"
        runNumber={17}
        runName={runName}
        dotClass="bg-success"
        statusLabel="Succeeded"
      />
    </MemoryRouter>,
  )
}

describe('RunListItem', () => {
  it('renders the canonical trimmed run title', () => {
    renderItem('  Evaluation  ')

    expect(screen.getByTitle('#17 · Evaluation')).toHaveTextContent('#17 · Evaluation')
  })

  it('uses the canonical fallback for a whitespace-only name', () => {
    renderItem('   ')

    expect(screen.getByTitle('#17 · Run')).toHaveTextContent('#17 · Run')
  })
})
