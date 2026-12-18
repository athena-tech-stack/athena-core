import { fireEvent, render, screen } from '@testing-library/react'
import { beforeEach, describe, expect, it, vi } from 'vitest'

import ProfileSection from '../ProfileSection'

const mocks = vi.hoisted(() => ({
  data: undefined as { display_name: string; email: string } | undefined,
  isError: false,
  refetch: vi.fn(),
}))

vi.mock('@/api/hooks', () => ({
  useCurrentUser: () => ({
    data: mocks.data,
    isError: mocks.isError,
    refetch: mocks.refetch,
  }),
}))

vi.mock('@product/surfaces/profile', () => ({
  default: () => <div>Profile plan</div>,
}))

describe('ProfileSection', () => {
  beforeEach(() => {
    vi.clearAllMocks()
    mocks.data = undefined
    mocks.isError = false
  })

  it('waits for an account snapshot instead of fabricating profile fields', () => {
    render(<ProfileSection />)

    expect(screen.getByRole('status', { name: 'Loading' })).toBeInTheDocument()
    expect(screen.queryByText('Loading profile...')).not.toBeInTheDocument()
    expect(screen.queryByText('-')).not.toBeInTheDocument()
  })

  it('offers a compact retry after a failed first read', () => {
    mocks.isError = true

    render(<ProfileSection />)

    expect(screen.getByText('Profile is unavailable.')).toBeInTheDocument()
    expect(screen.queryByText('-')).not.toBeInTheDocument()
    fireEvent.click(screen.getByRole('button', { name: 'Retry' }))
    expect(mocks.refetch).toHaveBeenCalledOnce()
  })

  it('keeps a cached account visible through a refresh failure', () => {
    mocks.data = { display_name: 'Cached User', email: 'cached@example.com' }
    mocks.isError = true

    render(<ProfileSection />)

    expect(screen.getByText('Cached User')).toBeInTheDocument()
    expect(screen.getByText('cached@example.com')).toBeInTheDocument()
    expect(screen.queryByText('Profile is unavailable.')).not.toBeInTheDocument()
  })
})
