import { render, screen } from '@testing-library/react'
import { describe, expect, it } from 'vitest'

import CenteredLoader from '../CenteredLoader'

describe('CenteredLoader', () => {
  it('exposes progress without rendering loading copy', () => {
    const { container } = render(<CenteredLoader />)

    expect(screen.getByRole('status', { name: 'Loading' })).toBeInTheDocument()
    expect(container).toHaveTextContent('')
    expect(container.querySelector('.animate-spin')).toBeInTheDocument()
  })

  it('can distinguish simultaneous loaders without showing their labels', () => {
    const { container } = render(<CenteredLoader label="Loading invoices" />)

    expect(screen.getByRole('status', { name: 'Loading invoices' })).toBeInTheDocument()
    expect(container).toHaveTextContent('')
  })
})
