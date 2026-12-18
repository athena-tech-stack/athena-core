import { fireEvent, render, screen } from '@testing-library/react'
import { MemoryRouter, Route, Routes } from 'react-router-dom'
import { beforeEach, describe, expect, it, vi } from 'vitest'

import { DesktopAppGuard, RequireAuth } from '../RouteGuards'
import { ErrorBoundary } from '../ErrorBoundary'

const mocks = vi.hoisted(() => ({ token: null as string | null, isMobile: false }))

vi.mock('@/stores/auth', () => ({
  useAuthStore: (selector: (state: { token: string | null }) => unknown) => selector({ token: mocks.token }),
}))
vi.mock('@/hooks/useIsMobile', () => ({ useIsMobile: () => mocks.isMobile }))

function Bomb({ explode }: { explode: boolean }) {
  if (explode) throw new Error('render exploded')
  return <div>Recovered child</div>
}

describe('route guards and error boundary', () => {
  beforeEach(() => {
    mocks.token = null
    mocks.isMobile = false
  })

  it('redirects anonymous users and renders authenticated child or outlet content', () => {
    const anonymous = render(
      <MemoryRouter initialEntries={['/private']}>
        <Routes>
          <Route path="/login" element={<div>Login route</div>} />
          <Route path="/private" element={<RequireAuth><div>Private child</div></RequireAuth>} />
        </Routes>
      </MemoryRouter>,
    )
    expect(screen.getByText('Login route')).toBeInTheDocument()
    anonymous.unmount()

    mocks.token = 'token'
    const child = render(
      <MemoryRouter><RequireAuth><div>Private child</div></RequireAuth></MemoryRouter>,
    )
    expect(screen.getByText('Private child')).toBeInTheDocument()
    child.unmount()

    render(
      <MemoryRouter initialEntries={['/private/nested']}>
        <Routes>
          <Route path="/private" element={<RequireAuth />}>
            <Route path="nested" element={<div>Outlet child</div>} />
          </Route>
        </Routes>
      </MemoryRouter>,
    )
    expect(screen.getByText('Outlet child')).toBeInTheDocument()
  })

  it('keeps desktop paths and preserves the full mobile return destination', () => {
    const desktop = render(
      <MemoryRouter><DesktopAppGuard><div>Desktop child</div></DesktopAppGuard></MemoryRouter>,
    )
    expect(screen.getByText('Desktop child')).toBeInTheDocument()
    desktop.unmount()

    mocks.isMobile = true
    render(
      <MemoryRouter initialEntries={['/app/labs/lab-1?tab=runs#selected']}>
        <Routes>
          <Route path="/app/labs/:id" element={<DesktopAppGuard><div>Hidden</div></DesktopAppGuard>} />
          <Route path="/app/mobile-unsupported" element={<div>Mobile unsupported</div>} />
        </Routes>
      </MemoryRouter>,
    )
    expect(screen.getByText('Mobile unsupported')).toBeInTheDocument()
  })

  it('reports render failures, supports custom fallback, and retries the default boundary', () => {
    const onError = vi.fn()
    const consoleError = vi.spyOn(console, 'error').mockImplementation(() => undefined)
    const custom = render(
      <ErrorBoundary scope="page" fallback={<div>Custom fallback</div>} onError={onError}>
        <Bomb explode />
      </ErrorBoundary>,
    )
    expect(screen.getByText('Custom fallback')).toBeInTheDocument()
    expect(onError).toHaveBeenCalledWith(expect.any(Error), expect.any(Object))
    custom.unmount()

    let explode = true
    function Retryable() {
      if (explode) throw new Error('retry me')
      return <div>Recovered child</div>
    }
    render(<ErrorBoundary scope="page"><Retryable /></ErrorBoundary>)
    expect(screen.getByRole('heading', { name: 'This view could not be displayed' })).toBeInTheDocument()
    expect(screen.queryByText('retry me')).not.toBeInTheDocument()
    explode = false
    fireEvent.click(screen.getByRole('button', { name: 'Try again' }))
    expect(screen.getByText('Recovered child')).toBeInTheDocument()
    consoleError.mockRestore()
  })
})
