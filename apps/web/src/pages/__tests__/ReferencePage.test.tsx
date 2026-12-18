import { render, screen, waitFor } from '@testing-library/react'
import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { MemoryRouter, Route, Routes, useLocation } from 'react-router-dom'
import { beforeEach, describe, expect, it, vi } from 'vitest'
import ReferencePage from '../ReferencePage'
import { referencesApi, type ReferenceLocation, type ReferenceType } from '@/api/references'

vi.mock('@/api/references', async original => ({ ...await original<typeof import('@/api/references')>(), referencesApi: { resolve: vi.fn() } }))
function Destination() { const route = useLocation(); return <output data-testid="destination">{route.pathname + route.search}</output> }
const location = (type: ReferenceType): ReferenceLocation => ({ lab_id: 'lab', target: { type, id: 'object' }, url: `${window.location.origin}/app/labs/lab/open/${type}/object`, status: 'available', label: 'Resource', session_id: 'owner-session', run_id: 'owner-run', node_id: null, attachment_id: 'owner-attachment' })
function mount(type: ReferenceType, search = '') {
  const client = new QueryClient({ defaultOptions: { queries: { retry: false } } })
  render(<QueryClientProvider client={client}><MemoryRouter initialEntries={[`/app/labs/lab/open/${type}/object${search}`]}><Routes>
    <Route path="/app/labs/:labId/open/:type/:id" element={<ReferencePage />} />
    <Route path="*" element={<Destination />} />
  </Routes></MemoryRouter></QueryClientProvider>)
}
beforeEach(() => vi.resetAllMocks())
describe('external resource browser entry', () => {
  it.each(['note', 'session', 'agent', 'run', 'gate'] as const)('resolves a %s in the URL lab before navigating', async type => {
    vi.mocked(referencesApi.resolve).mockResolvedValue(location(type))
    mount(type)
    const destination = await screen.findByTestId('destination')
    expect(referencesApi.resolve).toHaveBeenCalledWith('lab', { url: location(type).url })
    const params = new URLSearchParams(destination.textContent!.split('?')[1])
    if (type === 'note') expect(params.get('noteId')).toBe('object')
    if (type === 'session' || type === 'agent') expect(params.get('sessionId')).toBe('owner-session')
    if (type === 'session') {
      expect(params.has('tab')).toBe(false)
      expect(params.has('agentId')).toBe(false)
      expect(params.has('runId')).toBe(false)
    }
    if (type === 'agent') {
      expect(params.get('agentId')).toBe('object')
      expect(params.get('tab')).toBe('workspace')
    }
    if (type === 'run' || type === 'gate') expect(params.get('runId')).toBe('owner-run')
    if (type === 'gate') expect(params.get('gateId')).toBe('object')
  })
  it('preserves the exact Inspector attachment and ordered Run selection', async () => {
    vi.mocked(referencesApi.resolve).mockResolvedValue({ ...location('inspector'), view: { run_ids: ['second', 'first'] } })
    mount('inspector', '?run_ids=second%2Cfirst')
    const destination = await screen.findByTestId('destination')
    expect(destination).toHaveTextContent('/app/labs/lab?tab=runsView')
    expect(destination).toHaveTextContent('inspectorId=object')
    expect(destination).toHaveTextContent('runIds=second%2Cfirst')
    expect(destination).toHaveTextContent('attachmentId=owner-attachment')
    expect(destination).toHaveTextContent('sessionId=owner-session')
  })
  it.each(['deleted', 'unavailable'] as const)('keeps a %s link at an explanatory page', async status => {
    vi.mocked(referencesApi.resolve).mockResolvedValue({ ...location('note'), status })
    mount('note')
    await waitFor(() => expect(screen.getByText(status === 'deleted' ? 'Deleted' : 'Unavailable')).toBeInTheDocument())
    expect(screen.queryByTestId('destination')).toBeNull()
  })
})
