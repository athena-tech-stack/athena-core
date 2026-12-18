import { beforeEach, describe, expect, it, vi } from 'vitest'
import { fireEvent, render, screen, waitFor } from '@testing-library/react'
import { MemoryRouter, Route, Routes, useLocation } from 'react-router-dom'
import { QueryClient, QueryClientProvider } from '@tanstack/react-query'

import SettingsPage from '../SettingsPage'

// These cases exercise the Core settings menu in either product test tree.
vi.mock('@product/surfaces/settingsModel', () => import('@/core/surfaces/settingsModel'))

const currentUser = vi.hoisted(() => ({
  data: {
    email: 'test@example.com',
    display_name: 'Test User',
  } as { email: string; display_name: string } | undefined,
  isError: false,
  refetch: vi.fn(),
}))

vi.mock('@/stores/auth', () => ({
  useAuthStore: vi.fn((selector: (state: { logout: () => void }) => unknown) => selector({
    logout: vi.fn(),
  })),
}))

vi.mock('@/api/hooks', () => ({
  useCurrentUser: () => currentUser,
}))

vi.mock('@/components/settings/ProfileSection', () => ({
  default: () => <div data-testid="profile-section" />,
}))

vi.mock('@/components/settings/McpConnections', () => ({
  default: () => <div data-testid="mcp-connections" />,
}))

vi.mock('@/components/settings/AgentsSection', () => ({
  default: () => <div data-testid="models-section" />,
}))

vi.mock('@/pages/settings/UsagePage', () => ({
  default: () => <div data-testid="usage-page" />,
}))

vi.mock('@/pages/settings/StoragePage', () => ({
  default: () => <div data-testid="storage-page" />,
}))

vi.mock('@/pages/settings/TeamPage', () => ({
  default: () => <div data-testid="team-page" />,
}))

function LocationProbe() {
  const location = useLocation()
  return <div data-testid="location-search">{location.search}</div>
}

function renderComponent(initialEntry = '/app/settings') {
  const queryClient = new QueryClient({
    defaultOptions: { queries: { retry: false } },
  })

  return render(
    <QueryClientProvider client={queryClient}>
      <MemoryRouter initialEntries={[initialEntry]}>
        <Routes>
          <Route
            path="/app/settings"
            element={(
              <>
                <SettingsPage />
                <LocationProbe />
              </>
            )}
          />
        </Routes>
      </MemoryRouter>
    </QueryClientProvider>,
  )
}

describe('SettingsPage', () => {
  beforeEach(() => {
    vi.clearAllMocks()
    currentUser.data = {
      email: 'test@example.com',
      display_name: 'Test User',
    }
    currentUser.isError = false
  })

  it('normalizes invalid tabs to profile', async () => {
    renderComponent('/app/settings?tab=broken')

    await waitFor(() => {
      expect(screen.getByTestId('location-search')).toHaveTextContent('?tab=profile')
    })
    expect(screen.getByTestId('profile-section')).toBeInTheDocument()
  })

  it('uses shell-driven flex sizing instead of a fixed viewport offset', () => {
    const { container } = renderComponent()

    expect(container.firstElementChild).toHaveClass('flex-1')
    expect(container.firstElementChild).toHaveClass('items-start')
    expect(container.firstElementChild?.className).not.toContain('100vh-65px')
    expect(container.firstElementChild?.firstElementChild).toHaveClass('pb-6')
  })

  it('keeps the profile display name on one truncated line', () => {
    renderComponent()

    const displayName = screen.getByText('Test User')
    expect(displayName).toHaveClass('truncate')
    expect(displayName).toHaveClass('whitespace-nowrap')
  })

  it('keeps settings usable while offering account retry after a failed first read', () => {
    currentUser.data = undefined
    currentUser.isError = true

    renderComponent()

    expect(screen.getByText('Account unavailable')).toBeInTheDocument()
    expect(screen.getByRole('button', { name: 'Profile' })).toBeInTheDocument()
    expect(screen.getByRole('button', { name: 'Sign out' })).toBeInTheDocument()
    expect(screen.queryByText('User')).not.toBeInTheDocument()
    fireEvent.click(screen.getByRole('button', { name: 'Retry' }))
    expect(currentUser.refetch).toHaveBeenCalledOnce()
  })

  it('reserves the account summary silently during its first read', () => {
    currentUser.data = undefined

    renderComponent()

    expect(screen.queryByText('Loading account…')).not.toBeInTheDocument()
    expect(screen.queryByText('Account unavailable')).not.toBeInTheDocument()
    expect(screen.getByRole('button', { name: 'Profile' })).toBeInTheDocument()
  })

  it('keeps cached account identity visible through a refresh failure', () => {
    currentUser.isError = true

    renderComponent()

    expect(screen.getByText('Test User')).toBeInTheDocument()
    expect(screen.queryByText('Account unavailable')).not.toBeInTheDocument()
  })

  it('redirects legacy storage tab into usage storage section', async () => {
    renderComponent('/app/settings?tab=storage')

    await waitFor(() => {
      expect(screen.getByTestId('location-search')).toHaveTextContent('?tab=usage&section=storage')
    })
    expect(screen.getByTestId('usage-page')).toBeInTheDocument()
  })

  it('groups account and team settings separately with dividers and no section titles', () => {
    renderComponent('/app/settings?tab=mcp')

    expect(screen.getByTestId('mcp-connections')).toBeInTheDocument()
    expect(screen.getByRole('navigation', { name: 'Account settings' })).toContainElement(
      screen.getByRole('button', { name: 'MCP' }),
    )
    expect(screen.getByRole('navigation', { name: 'Team settings' })).toContainElement(
      screen.getByRole('button', { name: 'Developer' }),
    )
    expect(screen.queryByRole('button', { name: 'Agents' })).not.toBeInTheDocument()
    expect(screen.queryByRole('button', { name: 'Storage' })).not.toBeInTheDocument()
    expect(screen.queryByText(/^ACCOUNT$/i)).not.toBeInTheDocument()
  })

  it('redirects legacy ?tab=agents links to developer or mcp', async () => {
    renderComponent('/app/settings?tab=agents&section=mcp')

    await waitFor(() => {
      expect(screen.getByTestId('location-search')).toHaveTextContent('?tab=mcp')
    })
    expect(screen.getByTestId('mcp-connections')).toBeInTheDocument()
  })
})
