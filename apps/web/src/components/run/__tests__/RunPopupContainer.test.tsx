import { render, screen } from '@testing-library/react'
import { describe, expect, it } from 'vitest'

import RunPopupContainer from '../RunPopupContainer'

describe('RunPopupContainer', () => {
  it('renders one accessible full-height body without visible header chrome', () => {
    render(
      <RunPopupContainer ariaLabel="Artifacts" rightOffset={64}>
        <div>Overlay body</div>
      </RunPopupContainer>,
    )

    const overlay = screen.getByRole('region', { name: 'Artifacts' })
    expect(overlay).toHaveClass('inset-0')
    expect(overlay).toHaveClass('min-h-0')
    expect(overlay).toHaveStyle({ right: '64px' })
    expect(screen.getByText('Overlay body')).toBeInTheDocument()
    expect(screen.queryByRole('heading', { name: 'Artifacts' })).not.toBeInTheDocument()
    expect(screen.queryByRole('button', { name: /close/i })).not.toBeInTheDocument()
  })
})
