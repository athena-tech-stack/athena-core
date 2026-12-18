import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { fireEvent, render, screen, waitFor } from '@testing-library/react'
import { MemoryRouter } from 'react-router-dom'
import { beforeEach, describe, expect, it, vi } from 'vitest'
import McpAuthorizePage from '../McpAuthorizePage'

const mock = vi.hoisted(() => ({ token: null as string | null, get: vi.fn(), post: vi.fn(), accountReady: true }))
vi.mock('@/api/client', () => ({ api: { get: mock.get, post: mock.post } }))
vi.mock('@/api/hooks', () => ({ useCurrentUser: () => ({ data: mock.token && mock.accountReady ? { email: 'user@example.com' } : undefined }) }))
vi.mock('@/stores/auth', () => ({ useAuthStore: (select: (state: { token: string | null }) => unknown) => select({ token: mock.token }) }))
vi.mock('@product/surfaces/auth', () => ({ ProductAuthLayout: ({ children }: { children: React.ReactNode }) => <>{children}</> }))

const path = '/auth/mcp?client_id=client-1&state=client-state&resource=https%3A%2F%2Fbuildathena.dev%2Fmcp'
function show() {
  render(<QueryClientProvider client={new QueryClient({ defaultOptions: { queries: { retry: false } } })}>
    <MemoryRouter initialEntries={[path]}><McpAuthorizePage /></MemoryRouter>
  </QueryClientProvider>)
}

describe('MCP consent', () => {
  beforeEach(() => {
    mock.token = null
    mock.accountReady = true
    mock.get.mockReset()
    mock.post.mockReset()
  })
  it('preserves the authorization request through ordinary login', () => {
    show()
    expect(screen.getByRole('link', { name: 'Sign in' })).toHaveAttribute('href', `/login?return_to=${encodeURIComponent(path)}`)
    expect(mock.get).not.toHaveBeenCalled()
  })
  it('requires an explicit decision and preserves the exact request', async () => {
    mock.token = 'browser-login'
    mock.get.mockResolvedValue({ client_name: 'My coding agent', redirect_uri: 'https://client.test/callback', resource: 'https://buildathena.dev/mcp', scope: 'athena:tools' })
    mock.post.mockRejectedValue(new Error('Please reconnect'))
    show()
    await screen.findByRole('heading', { name: 'Authorize My coding agent' })
    expect(mock.post).not.toHaveBeenCalled()
    fireEvent.click(screen.getByRole('button', { name: 'Authorize' }))
    await waitFor(() => expect(mock.post).toHaveBeenCalledWith('/mcp/oauth/authorize', {
      approve: true, request: { client_id: 'client-1', state: 'client-state', resource: 'https://buildathena.dev/mcp' },
    }))
    expect(await screen.findByRole('alert')).toHaveTextContent('Could not complete authorization.')
  })
  it('offers no authorization button for an invalid request', async () => {
    mock.token = 'browser-login'
    mock.get.mockRejectedValue(new Error('Invalid callback'))
    show()
    await screen.findByRole('alert')
    expect(screen.queryByRole('button', { name: 'Authorize' })).not.toBeInTheDocument()
  })
  it('preserves denial as an explicit decision, including the original request', async () => {
    mock.token = 'browser-login'
    mock.get.mockResolvedValue({ client_name: 'My agent', redirect_uri: 'https://client.test/callback' })
    mock.post.mockRejectedValue(new Error('unconfirmed response'))
    show()
    fireEvent.click(await screen.findByRole('button', { name: 'Cancel' }))
    await waitFor(() => expect(mock.post).toHaveBeenCalledWith('/mcp/oauth/authorize', {
      approve: false, request: { client_id: 'client-1', state: 'client-state', resource: 'https://buildathena.dev/mcp' },
    }))
    expect(await screen.findByRole('alert')).toHaveTextContent('Could not complete cancellation.')
  })

  it('locks both actions while a submitted decision is pending', async () => {
    mock.token = 'browser-login'
    mock.get.mockResolvedValue({ client_name: 'My agent', redirect_uri: 'https://client.test/callback' })
    mock.post.mockReturnValue(new Promise(() => {}))
    show()
    const approve = await screen.findByRole('button', { name: 'Authorize' })
    fireEvent.click(approve)
    expect(approve).toBeDisabled()
    expect(approve).toHaveAttribute('aria-busy', 'true')
    expect(screen.getByRole('button', { name: 'Cancel' })).toBeDisabled()
    fireEvent.click(approve)
    expect(mock.post).toHaveBeenCalledTimes(1)
    expect(screen.getByText('Private Agents and connected endpoints')).toBeInTheDocument()
    expect(screen.getByText('Runs and managed agents may incur charges.')).toBeInTheDocument()
  })

  it('waits for account identity before allowing a grant', async () => {
    mock.token = 'browser-login'
    mock.accountReady = false
    mock.get.mockResolvedValue({ client_name: 'My agent', redirect_uri: 'https://client.test/callback' })
    show()
    expect(await screen.findByRole('button', { name: 'Authorize' })).toBeDisabled()
    expect(screen.getByRole('button', { name: 'Cancel' })).toBeEnabled()
    expect(screen.getByRole('status', { name: 'Loading account' })).toBeInTheDocument()
    expect(mock.post).not.toHaveBeenCalled()
  })

})
