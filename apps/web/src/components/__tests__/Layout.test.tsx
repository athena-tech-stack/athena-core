import type { ReactNode } from 'react'
import { describe, expect, it, vi } from 'vitest'
import { render, screen } from '@testing-library/react'
import { MemoryRouter, Route, Routes } from 'react-router-dom'

import Layout from '../Layout'

vi.mock('@/components/AppShellHeader', () => ({
  default: () => <div data-testid="app-shell-header" />,
}))

vi.mock('@/context/DiscoveryContext', () => ({
  DiscoveryProvider: ({ children }: { children: ReactNode }) => <>{children}</>,
}))

describe('Layout', () => {
  it('renders the application shell with a bounded main content area', () => {
    render(
      <MemoryRouter initialEntries={['/app/labs']}>
        <Routes>
          <Route path="/app" element={<Layout />}>
            <Route path="labs" element={<div data-testid="outlet" />} />
          </Route>
        </Routes>
      </MemoryRouter>,
    )

    expect(screen.getByTestId('app-shell-header')).toBeInTheDocument()
    expect(screen.getByTestId('outlet')).toBeInTheDocument()
    expect(screen.getByRole('main')).toHaveClass('min-h-0')
  })
})
