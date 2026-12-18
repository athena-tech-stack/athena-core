import { render, screen } from '@testing-library/react'
import { MemoryRouter, Route, Routes } from 'react-router-dom'
import { beforeEach, describe, expect, it, vi } from 'vitest'

import MobileUnsupportedPage from '../MobileUnsupportedPage'

const mockUseIsMobile = vi.fn()

vi.mock('@/hooks/useIsMobile', () => ({
  useIsMobile: () => mockUseIsMobile(),
}))

function renderPage(initialEntry: string) {
  return render(
    <MemoryRouter initialEntries={[initialEntry]}>
      <Routes>
        <Route path="/app/mobile-unsupported" element={<MobileUnsupportedPage />} />
        <Route path="/app/labs" element={<div>Labs page</div>} />
      </Routes>
    </MemoryRouter>,
  )
}

describe('MobileUnsupportedPage', () => {
  beforeEach(() => {
    vi.clearAllMocks()
    mockUseIsMobile.mockReturnValue(true)
  })

  it('shows the desktop-only beta message and preserved destination on mobile', () => {
    renderPage('/app/mobile-unsupported?next=%2Fapp%2Flabs%3Ftab%3Druns')

    expect(screen.getByRole('heading', { name: 'Desktop browser required' })).toBeInTheDocument()
    expect(
      screen.getByText('The beta app is currently desktop-only. You are still signed in, but this workspace experience is not available on mobile yet.'),
    ).toBeInTheDocument()
    expect(screen.getByText('/app/labs?tab=runs')).toBeInTheDocument()
    expect(screen.getByRole('link', { name: 'Home' })).toHaveAttribute('href', '/')
    expect(screen.queryByRole('link', { name: 'Retry desktop route' })).not.toBeInTheDocument()
  })

  it('returns to the next route when opened on desktop', () => {
    mockUseIsMobile.mockReturnValue(false)

    renderPage('/app/mobile-unsupported?next=%2Fapp%2Flabs')

    expect(screen.getByText('Labs page')).toBeInTheDocument()
  })

  it.each([
    '/app/mobile-unsupported?next=https%3A%2F%2Fphish.example',
    '/app/mobile-unsupported?next=%2F%2Fphish.example',
    '/app/mobile-unsupported?next=javascript%3Aalert(1)',
    '/app/mobile-unsupported?next=%2Fsettings',
    '/app/mobile-unsupported?next=app%2Flabs',
    '/app/mobile-unsupported?next=%20%2Fapp%2Flabs',
  ])('falls back to /app/labs for invalid next targets: %s', (entry) => {
    renderPage(entry)

    expect(screen.getByText('/app/labs')).toBeInTheDocument()
    expect(screen.getByRole('link', { name: 'Home' })).toHaveAttribute('href', '/')
  })

  it('falls back to /app/labs on desktop for invalid next targets', () => {
    mockUseIsMobile.mockReturnValue(false)

    renderPage('/app/mobile-unsupported?next=https%3A%2F%2Fphish.example')

    expect(screen.getByText('Labs page')).toBeInTheDocument()
  })
})
