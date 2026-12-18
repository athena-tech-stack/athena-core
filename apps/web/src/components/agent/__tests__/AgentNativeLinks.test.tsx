import { act, fireEvent, render, screen, waitFor } from '@testing-library/react'
import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { MemoryRouter, useLocation } from 'react-router-dom'
import { beforeEach, describe, expect, it, vi } from 'vitest'
import BuildOutputStream from '../BuildOutputStream'
import { ReferenceProvider } from '@/components/references/ReferenceProvider'
import { ReferenceLink } from '@/components/references/ReferenceLink'
import { referencesApi, type ReferenceLocation, type ReferenceTarget } from '@/api/references'
import { api, ApiError } from '@/api/client'

vi.mock('@/api/references', async original => ({ ...await original<typeof import('@/api/references')>(), referencesApi: { resolve: vi.fn() } }))
vi.mock('@/api/client', async original => ({ ...await original<typeof import('@/api/client')>(), api: { get: vi.fn() } }))

const id = '629362bb-5d68-40b8-ace0-7de4d8f0fe9d'
const resourceUrl = (type: string, targetId = id) => `${window.location.origin}/app/labs/lab/open/${type}/${targetId}`
const runUrl = resourceUrl('run')
const location = (type: ReferenceTarget['type'] = 'run'): ReferenceLocation => ({ lab_id: 'lab', url: resourceUrl(type), attachment_id: null, status: 'available', label: 'Resolved resource name', target: { type, id }, session_id: 'origin-session', run_id: id, node_id: null })
function CurrentRoute() { return <output data-testid="route">{useLocation().search}</output> }
function mount(content: string, showFooter = false) {
  const onOpenRun = vi.fn()
  const onOpenNote = vi.fn()
  const onOpenAgent = vi.fn()
  const onOpenSession = vi.fn()
  const client = new QueryClient({ defaultOptions: { queries: { retry: false } } })
  const view = (body: string) => <QueryClientProvider client={client}><MemoryRouter initialEntries={['/app/labs/lab?tab=runsView&runId=current-run']}>
    <ReferenceProvider labId="lab" onOpenRun={onOpenRun} onOpenNote={onOpenNote} onOpenAgent={onOpenAgent} onOpenSession={onOpenSession} beginNavigation={() => commit => { commit(); return true }}>
      <BuildOutputStream outputs={[{ type: 'text', content: body, metadata: { role: 'assistant', stream_id: 'live' } }]} isRunning />
      {showFooter && <ReferenceLink href={runUrl} inline={false} />}
    </ReferenceProvider><CurrentRoute />
  </MemoryRouter></QueryClientProvider>
  return { ...render(view(content)), update: view, onOpenRun, onOpenNote, onOpenAgent, onOpenSession }
}

beforeEach(() => {
  vi.resetAllMocks()
  vi.mocked(referencesApi.resolve).mockResolvedValue(location())
  vi.mocked(api.get).mockResolvedValue({ id, run_number: 4, name: 'Resolved resource name', launch_session_id: 'origin-session' })
})

describe('Agent resource links', () => {
  it('resolves repeated Markdown links once, preserves authored labels, and opens the run through shared navigation', async () => {
    const { onOpenRun } = mount(`Review [Run 4](${runUrl}) and [the same evidence](${runUrl}).`)
    const link = await screen.findByRole('link', { name: 'Run 4' })
    await waitFor(() => expect(link).not.toHaveAttribute('aria-disabled', 'true'))
    expect(link).toHaveAttribute('title', 'Resolved resource name')
    expect(link.querySelector('svg')).not.toBeNull()
    expect(link.querySelector('.rounded-md')).toBeNull()
    expect(screen.getByRole('link', { name: 'the same evidence' })).not.toHaveAttribute('aria-disabled', 'true')
    expect(referencesApi.resolve).toHaveBeenCalledTimes(1)
    expect(screen.queryByRole('group', { name: 'Note links' })).toBeNull()
    fireEvent.click(link)
    await waitFor(() => expect(onOpenRun).toHaveBeenCalledWith(id, { targetLaunchSessionId: 'origin-session' }))
  })

  it('leaves incomplete streamed links as text and resolves a completed link without reparsing it on subsequent text updates', async () => {
    const { rerender, update } = mount(`See [Run 4](${window.location.origin}/app/labs/lab/open/run/`)
    expect(referencesApi.resolve).not.toHaveBeenCalled()
    rerender(update(`See [Run 4](${runUrl})`))
    await waitFor(() => expect(screen.getByRole('link', { name: 'Run 4' })).not.toHaveAttribute('aria-disabled', 'true'))
    rerender(update(`See [Run 4](${runUrl}) for the result.`))
    expect(referencesApi.resolve).toHaveBeenCalledTimes(1)
  })

  it('shows opening feedback only on the clicked occurrence, leaving repeated links and the footer usable', async () => {
    const { onOpenRun } = mount(`[Run 4](${runUrl}) and [same run](${runUrl}).`, true)
    const link = await screen.findByRole('link', { name: 'Run 4' })
    await waitFor(() => expect(link).not.toHaveAttribute('aria-disabled', 'true'))
    const other = screen.getByRole('link', { name: 'same run' })
    const footer = screen.getByRole('link', { name: /Resolved resource name/ })
    await waitFor(() => expect(footer).toHaveTextContent('#4 · Resolved resource name'))
    expect(footer).toHaveAttribute('title', '#4 · Resolved resource name')
    expect(other).toHaveTextContent('same run')
    let finish!: (value: ReferenceLocation) => void
    const pending = new Promise<ReferenceLocation>(resolve => { finish = resolve })
    vi.mocked(referencesApi.resolve).mockReturnValueOnce(pending)

    fireEvent.click(link)
    await waitFor(() => expect(link).toHaveAttribute('aria-busy', 'true'))
    expect(link).toHaveAttribute('aria-disabled', 'true')
    expect(screen.getAllByRole('status', { name: 'Opening link' })).toHaveLength(1)
    for (const untouched of [other, footer]) {
      expect(untouched).not.toHaveAttribute('aria-disabled', 'true')
      expect(untouched).toHaveAttribute('aria-busy', 'false')
    }
    expect(onOpenRun).not.toHaveBeenCalled()

    // Opening another occurrence takes over navigation without waiting on the first.
    fireEvent.click(footer)
    await waitFor(() => expect(onOpenRun).toHaveBeenCalledTimes(1))
    expect(link).not.toHaveAttribute('aria-disabled', 'true')
    expect(link).toHaveAttribute('aria-busy', 'false')
    await act(async () => { finish(location()); await pending })
    expect(onOpenRun).toHaveBeenCalledTimes(1)
  })

  it('keeps an opening failure and retry on the clicked occurrence', async () => {
    const { onOpenRun } = mount(`[Run 4](${runUrl}) and [same run](${runUrl}).`, true)
    const link = await screen.findByRole('link', { name: 'Run 4' })
    await waitFor(() => expect(link).not.toHaveAttribute('aria-disabled', 'true'))
    vi.mocked(referencesApi.resolve).mockRejectedValueOnce(new TypeError('Network unavailable'))
    fireEvent.click(link)
    const retry = await screen.findByRole('button', { name: 'Retry' })
    expect(screen.getAllByRole('button', { name: 'Retry' })).toHaveLength(1)
    expect(screen.getByRole('link', { name: 'same run' })).not.toHaveAttribute('aria-disabled', 'true')
    expect(screen.getByRole('link', { name: /Resolved resource name/ })).not.toHaveAttribute('aria-disabled', 'true')
    fireEvent.click(retry)
    await waitFor(() => expect(onOpenRun).toHaveBeenCalledTimes(1))
    expect(screen.queryByRole('button', { name: 'Retry' })).toBeNull()
    expect(link).not.toHaveAttribute('aria-disabled', 'true')
  })

  it('keeps web links, code, images, and HTML out of resource navigation', () => {
    mount(`[website](https://example.test)\n\n\`[code](${runUrl})\`\n\n![image](${runUrl})\n\n<a href="${runUrl}">HTML</a>\n\n[unsafe](javascript:alert(1))`)
    expect(screen.getByRole('link', { name: 'website' })).toHaveAttribute('href', 'https://example.test')
    expect(screen.getByText(`[code](${runUrl})`).tagName).toBe('CODE')
    expect(screen.queryByRole('link', { name: 'unsafe' })).toBeNull()
    expect(referencesApi.resolve).not.toHaveBeenCalled()
  })

  it.each(['deleted', 'unavailable'] as const)('keeps %s targets readable and disabled', async status => {
    vi.mocked(referencesApi.resolve).mockResolvedValue({ ...location(), status })
    mount(`[original label](${runUrl})`)
    await waitFor(() => expect(screen.getByRole('link', { name: new RegExp(`original label.*${status === 'deleted' ? 'Deleted' : 'Unavailable'}`) })).toHaveAttribute('aria-disabled', 'true'))
    expect(screen.queryByRole('button', { name: 'Retry' })).toBeNull()
    expect(api.get).not.toHaveBeenCalled()
  })

  it('shows invalid resource URLs as unavailable without making a browser link', async () => {
    vi.mocked(referencesApi.resolve).mockRejectedValue(new ApiError(400, 'Invalid reference'))
    mount(`[bad link](${resourceUrl('run', 'not-a-uuid')})`)
    expect(await screen.findByRole('link', { name: /bad link.*Unavailable/ })).toHaveAttribute('aria-disabled', 'true')
    expect(screen.getByRole('link')).not.toHaveAttribute('href')
  })

  it.each(['note', 'session', 'agent'] as const)('opens an authorized %s in its existing surface', async type => {
    vi.mocked(referencesApi.resolve).mockResolvedValue({ ...location(type), session_id: 'session' })
    const { onOpenNote, onOpenAgent, onOpenSession } = mount(`[open](${resourceUrl(type)})`)
    const link = await screen.findByRole('link', { name: 'open' })
    await waitFor(() => expect(link).not.toHaveAttribute('aria-disabled', 'true'))
    fireEvent.click(link)
    if (type === 'note') await waitFor(() => expect(onOpenNote).toHaveBeenCalledWith(id))
    else if (type === 'agent') {
      await waitFor(() => expect(onOpenAgent).toHaveBeenCalledWith({ sessionId: 'session', agentId: id }))
      expect(screen.getByTestId('route')).toHaveTextContent('?tab=runsView&runId=current-run')
    }
    else {
      await waitFor(() => expect(onOpenSession).toHaveBeenCalledWith({ sessionId: 'session' }))
      expect(screen.getByTestId('route')).toHaveTextContent('?tab=runsView&runId=current-run')
      expect(onOpenAgent).not.toHaveBeenCalled()
    }
  })

  it('preserves exact Run/node provenance when opening a controller Agent', async () => {
    vi.mocked(referencesApi.resolve).mockResolvedValue({ ...location('agent'), session_id: 'session', run_id: 'controller-run', node_id: 'controller-node' })
    const { onOpenAgent } = mount(`[controller](${resourceUrl('agent')})`)
    const link = await screen.findByRole('link', { name: 'controller' })
    await waitFor(() => expect(link).not.toHaveAttribute('aria-disabled', 'true'))
    fireEvent.click(link)
    await waitFor(() => expect(onOpenAgent).toHaveBeenCalledWith({
      sessionId: 'session', agentId: id, controller: { runId: 'controller-run', nodeId: 'controller-node' },
    }))
  })

  it('discards navigation when its transcript unmounts while resolution is pending', async () => {
    const { unmount, onOpenRun } = mount(`[Run 4](${runUrl})`)
    const link = await screen.findByRole('link', { name: 'Run 4' })
    await waitFor(() => expect(link).not.toHaveAttribute('aria-disabled', 'true'))
    let finish!: (value: ReferenceLocation) => void
    const pending = new Promise<ReferenceLocation>(resolve => { finish = resolve })
    vi.mocked(referencesApi.resolve).mockReturnValueOnce(pending)
    fireEvent.click(link)
    await waitFor(() => expect(referencesApi.resolve).toHaveBeenCalledTimes(2))
    unmount()
    await act(async () => { finish(location()); await pending })
    expect(onOpenRun).not.toHaveBeenCalled()
  })
})
