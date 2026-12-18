import { render, screen } from '@testing-library/react'
import { Bot } from 'lucide-react'
import { describe, expect, it } from 'vitest'

import { HomePanelShell, HomePanelSkeleton } from '../HomePanelShell'

describe('HomePanelShell', () => {
  it('clips header backgrounds inside the rounded panel border', () => {
    render(
      <HomePanelShell title="Example" icon={Bot}>
        Body
      </HomePanelShell>,
    )

    const panel = screen.getByText('Example').closest('.rounded-xl')
    expect(panel).toHaveClass('overflow-hidden', 'rounded-xl', 'border', 'border-line')
  })

  it('uses the same clipped container for skeletons', () => {
    const { container } = render(<HomePanelSkeleton />)

    expect(container.firstElementChild).toHaveClass('overflow-hidden', 'rounded-xl', 'border', 'border-line')
  })
})
