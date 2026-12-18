import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { act, render, screen, within } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'

import McpConnections from '../McpConnections'

const apiMock = vi.hoisted(() => ({
  get: vi.fn(),
  delete: vi.fn(),
}))

vi.mock('@/api/client', () => ({ api: apiMock }))

function renderConnections() {
  const queryClient = new QueryClient({
    defaultOptions: { queries: { retry: false } },
  })
  const view = render(
    <QueryClientProvider client={queryClient}>
      <McpConnections />
    </QueryClientProvider>,
  )
  return { ...view, queryClient }
}

describe('McpConnections', () => {
  beforeEach(() => {
    vi.clearAllMocks()
    apiMock.get.mockResolvedValue({ grants: [] })
    vi.stubGlobal('fetch', vi.fn().mockResolvedValue(new Response(
      JSON.stringify({ resource: 'http://localhost:8000/mcp' }),
      { status: 200, headers: { 'Content-Type': 'application/json' } },
    )))
  })

  afterEach(() => vi.unstubAllGlobals())

  it('keeps connected agents visible after a background refresh fails', async () => {
    apiMock.get.mockResolvedValueOnce({ grants: [{
      id: 'grant-1', client_name: 'Codex', expires_at: '2027-01-01T00:00:00Z',
    }] })
    const { queryClient } = renderConnections()
    expect(await screen.findByText('Codex')).toBeInTheDocument()

    apiMock.get.mockRejectedValueOnce(new Error('Offline'))
    await act(async () => {
      await queryClient.invalidateQueries({ queryKey: ['mcp-grants'] })
    })

    expect(queryClient.getQueryState(['mcp-grants'])?.status).toBe('error')
    expect(screen.getByText('Codex')).toBeInTheDocument()
    expect(screen.getByRole('button', { name: 'Delete connection Codex' })).toBeEnabled()
    expect(screen.queryByText('Unable to load connected agents.')).not.toBeInTheDocument()
    expect(screen.queryByRole('button', { name: 'Retry' })).not.toBeInTheDocument()
  })

  it('offers recovery when the initial request fails', async () => {
    const user = userEvent.setup()
    apiMock.get.mockRejectedValueOnce(new Error('Offline'))
    renderConnections()
    await user.click(await screen.findByRole('button', { name: 'Retry' }))
    expect(await screen.findByText('No agents connected.')).toBeInTheDocument()
  })

  it('uses the shared empty state and presents copyable client setup commands', async () => {
    const user = userEvent.setup()
    renderConnections()

    expect(await screen.findByText('No agents connected.')).toBeInTheDocument()
    await user.click(screen.getByRole('button', { name: 'Add agent' }))

    const dialog = screen.getByRole('dialog', { name: 'Connect an agent' })
    const mcpUrl = 'http://localhost:8000/mcp'
    expect(await within(dialog).findByText(`claude mcp add --transport http athenalabs ${mcpUrl}`)).toBeInTheDocument()
    expect(within(dialog).queryByText(`codex mcp add athenalabs --url ${mcpUrl}`)).not.toBeInTheDocument()

    await user.click(within(dialog).getByRole('tab', { name: 'Codex' }))
    expect(within(dialog).getByText(`codex mcp add athenalabs --url ${mcpUrl}`)).toBeInTheDocument()
    expect(within(dialog).queryByText(`claude mcp add --transport http athenalabs ${mcpUrl}`)).not.toBeInTheDocument()
  })
})
