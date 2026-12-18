import { render, screen } from '@testing-library/react'
import { MemoryRouter, Route, Routes, useLocation } from 'react-router-dom'
import { beforeEach, describe, expect, it, vi } from 'vitest'

import { DesktopAppGuard, RedirectIfAuthenticated, RequireAuth } from '../RouteGuards'

const mockUseIsMobile = vi.fn()
const mockUseAuthStore = vi.fn()

vi.mock('@/hooks/useIsMobile', () => ({
  useIsMobile: () => mockUseIsMobile(),
}))

vi.mock('@/stores/auth', () => ({
  useAuthStore: (selector: (state: { token: string | null }) => unknown) =>
    mockUseAuthStore(selector),
}))

function renderWithRouter(initialEntries: string[], routes: React.ReactNode) {
  return render(
    <MemoryRouter initialEntries={initialEntries}>
      <Routes>{routes}</Routes>
    </MemoryRouter>,
  )
}

function LocationEcho() {
  const location = useLocation()
  return <div>{`${location.pathname}${location.search}`}</div>
}

describe('RouteGuards', () => {
  beforeEach(() => {
    vi.clearAllMocks()
    mockUseIsMobile.mockReturnValue(false)
    mockUseAuthStore.mockImplementation((selector) => selector({ token: 'token-1' }))
  })

  it('redirects unauthenticated users to login', () => {
    mockUseAuthStore.mockImplementation((selector) => selector({ token: null }))

    renderWithRouter(
      ['/app/labs'],
      <>
        <Route
          path="/app/labs"
          element={(
            <RequireAuth>
              <div>Private labs</div>
            </RequireAuth>
          )}
        />
        <Route path="/login" element={<div>Login page</div>} />
      </>,
    )

    expect(screen.getByText('Login page')).toBeInTheDocument()
    expect(screen.queryByText('Private labs')).not.toBeInTheDocument()
  })

  it('preserves an external resource link and its exact Inspector Run selection through sign-in', () => {
    mockUseAuthStore.mockImplementation(selector => selector({ token: null }))
    const destination = '/app/labs/lab/open/inspector/inspector?run_ids=second%2Cfirst'
    renderWithRouter([destination], <>
      <Route path="/app/labs/:lab/open/:type/:id" element={<RequireAuth><div>Inspector</div></RequireAuth>} />
      <Route path="/login" element={<LocationEcho />} />
    </>)
    expect(screen.getByText(`/login?return_to=${encodeURIComponent(destination)}`)).toBeInTheDocument()
  })

  it('redirects mobile app visits to the mobile unsupported route and preserves next', () => {
    mockUseIsMobile.mockReturnValue(true)

    renderWithRouter(
      ['/app/labs?tab=runs'],
      <>
        <Route
          path="/app/labs"
          element={(
            <DesktopAppGuard>
              <div>Desktop labs</div>
            </DesktopAppGuard>
          )}
        />
        <Route path="/app/mobile-unsupported" element={<LocationEcho />} />
      </>,
    )

    expect(
      screen.getByText('/app/mobile-unsupported?next=%2Fapp%2Flabs%3Ftab%3Druns'),
    ).toBeInTheDocument()
    expect(screen.queryByText('Desktop labs')).not.toBeInTheDocument()
  })

  it('allows desktop app visits through', () => {
    renderWithRouter(
      ['/app/labs'],
      <Route
        path="/app/labs"
        element={(
          <DesktopAppGuard>
            <div>Desktop labs</div>
          </DesktopAppGuard>
        )}
      />,
    )

    expect(screen.getByText('Desktop labs')).toBeInTheDocument()
  })

  it('redirects already-authenticated users off guest-only routes to /app/labs by default', () => {
    renderWithRouter(
      ['/login'],
      <>
        <Route
          path="/login"
          element={(
            <RedirectIfAuthenticated>
              <div>Login page</div>
            </RedirectIfAuthenticated>
          )}
        />
        <Route path="/app/labs" element={<LocationEcho />} />
      </>,
    )

    expect(screen.getByText('/app/labs')).toBeInTheDocument()
    expect(screen.queryByText('Login page')).not.toBeInTheDocument()
  })

  it('redirects already-authenticated users to a safe return_to target', () => {
    renderWithRouter(
      ['/login?return_to=%2Fauth%2Fmcp%3Fclient_id%3Dclient-1'],
      <>
        <Route
          path="/login"
          element={(
            <RedirectIfAuthenticated>
              <div>Login page</div>
            </RedirectIfAuthenticated>
          )}
        />
        <Route path="/auth/mcp" element={<LocationEcho />} />
      </>,
    )

    expect(screen.getByText('/auth/mcp?client_id=client-1')).toBeInTheDocument()
  })

  it('redirects already-authenticated users with an invite query to /invite/:token', () => {
    renderWithRouter(
      ['/register?invite=abc%20123'],
      <>
        <Route
          path="/register"
          element={(
            <RedirectIfAuthenticated>
              <div>Register page</div>
            </RedirectIfAuthenticated>
          )}
        />
        <Route path="/invite/:token" element={<LocationEcho />} />
      </>,
    )

    expect(screen.getByText('/invite/abc%20123')).toBeInTheDocument()
  })

  it('ignores guest-only return_to values to prevent redirect loops', () => {
    renderWithRouter(
      ['/login?return_to=%2Flogin'],
      <>
        <Route
          path="/login"
          element={(
            <RedirectIfAuthenticated>
              <div>Login page</div>
            </RedirectIfAuthenticated>
          )}
        />
        <Route path="/app/labs" element={<LocationEcho />} />
      </>,
    )

    expect(screen.getByText('/app/labs')).toBeInTheDocument()
  })

  it('keeps guest-only routes mounted when authentication completes after mount', () => {
    mockUseAuthStore.mockImplementation((selector) => selector({ token: null }))

    const { rerender } = render(
      <MemoryRouter initialEntries={['/login?invite=abc123']}>
        <Routes>
          <Route
            path="/login"
            element={(
              <RedirectIfAuthenticated>
                <div>Login page</div>
              </RedirectIfAuthenticated>
            )}
          />
          <Route path="/invite/:token" element={<LocationEcho />} />
        </Routes>
      </MemoryRouter>,
    )

    expect(screen.getByText('Login page')).toBeInTheDocument()

    mockUseAuthStore.mockImplementation((selector) => selector({ token: 'token-1' }))
    rerender(
      <MemoryRouter initialEntries={['/login?invite=abc123']}>
        <Routes>
          <Route
            path="/login"
            element={(
              <RedirectIfAuthenticated>
                <div>Login page</div>
              </RedirectIfAuthenticated>
            )}
          />
          <Route path="/invite/:token" element={<LocationEcho />} />
        </Routes>
      </MemoryRouter>,
    )

    expect(screen.getByText('Login page')).toBeInTheDocument()
  })

})
