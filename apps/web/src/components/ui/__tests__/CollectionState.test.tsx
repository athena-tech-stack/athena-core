import { fireEvent, render, screen } from '@testing-library/react'
import { Key } from 'lucide-react'
import { describe, expect, it, vi } from 'vitest'

import CollectionState from '../CollectionState'

describe('CollectionState', () => {
  it('renders a retryable error treatment', () => {
    const onRetry = vi.fn()
    render(
      <CollectionState
        kind="error"
        title="Unable to load secrets."
        onRetry={onRetry}
      />,
    )

    expect(screen.getByRole('alert')).toHaveTextContent('Unable to load secrets.')
    fireEvent.click(screen.getByRole('button', { name: 'Retry' }))
    expect(onRetry).toHaveBeenCalledTimes(1)
  })

  it('renders the shared empty treatment', () => {
    render(
      <CollectionState
        kind="empty"
        icon={Key}
        title="No secrets configured."
        description="Add a secret to continue."
      />,
    )

    expect(screen.getByText('No secrets configured.')).toBeInTheDocument()
    expect(screen.getByText('Add a secret to continue.')).toBeInTheDocument()
  })
})
