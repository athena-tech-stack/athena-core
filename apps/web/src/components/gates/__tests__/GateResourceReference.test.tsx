import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { render, screen } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { MemoryRouter, Route, Routes, useLocation } from 'react-router-dom'
import { useEffect } from 'react'
import { vi } from 'vitest'
import { referencesApi } from '@/api/references'
import { GateAgentReference, GateWakeReference } from '../GateResourceReference'

vi.mock('@/api/references', async (importOriginal) => ({
  ...(await importOriginal<typeof import('@/api/references')>()),
  referencesApi: { resolve: vi.fn() },
}))

const mockUseSessionTranscript = vi.fn<() => { data?: { ordinal?: number; display_name?: string; starter_preview?: string } }>()

vi.mock('@/api/hooks/sessionTranscripts', () => ({
  useSessionTranscript: () => mockUseSessionTranscript(),
}))

beforeEach(() => {
  mockUseSessionTranscript.mockReturnValue({ data: { ordinal: 2, display_name: 'Agent 2', starter_preview: 'Empty agent' } })
})

it.each([
  { controller: false, activity: false },
  { controller: false, activity: true },
  { controller: true, activity: false },
  { controller: true, activity: true },
])('opens the exact Agent while retaining the selected gate (controller: $controller, activity: $activity)', async ({ controller, activity }) => {
  vi.mocked(referencesApi.resolve).mockResolvedValue({ status: 'available', label: 'Agent 2',
    target: { type: 'agent', id: 'agent-b' }, session_id: 'session-b',
    run_id: controller ? 'parent-run' : null, node_id: controller ? 'controller-node' : null,
  })
  const mounted = vi.fn()
  function Surface() {
    const location = useLocation()
    useEffect(() => { mounted() }, [])
    return <>{activity
      ? <GateAgentReference agentId="agent-b" sourceRunId="run-a" sourceGateId="gate-selected" />
      : <GateWakeReference sourceRunId="run-a" sourceGateId="gate-selected" action={{ action: 'wake', action_params: {
        agent_mode: 'exact', agent_id: 'agent-b', context: 'Review this run.',
      } }} />
    }<output>{location.search}</output></>
  }
  // The user can select another gate locally without updating the original deep link.
  render(<QueryClientProvider client={new QueryClient()}><MemoryRouter initialEntries={['/app/labs/lab-a?tab=runsView&runId=run-a&gateId=gate-old&sessionId=session-a']}>
    <Routes><Route path="/app/labs/:labId" element={<Surface />} /></Routes>
  </MemoryRouter></QueryClientProvider>)
  await userEvent.click(await screen.findByRole('link', { name: 'Agent 2' }))
  const query = new URLSearchParams(screen.getByRole('status').textContent ?? '')
  expect(query.get('runId')).toBe('run-a')
  expect(query.get('gateId')).toBe('gate-selected')
  expect(query.get('sessionId')).toBe('session-b')
  expect(query.get('agentId')).toBe('agent-b')
  expect(query.get('sessionContextRunId')).toBe(controller ? 'parent-run' : null)
  expect(query.get('sessionContextNodeId')).toBe(controller ? 'controller-node' : null)
  expect(mounted).toHaveBeenCalledTimes(1)
})

it('keeps lazy wake settings in the shared hover tooltip', async () => {
  render(<QueryClientProvider client={new QueryClient()}><MemoryRouter>
    <GateWakeReference sourceRunId="run-a" sourceGateId="gate-a" action={{ action: 'wake', action_params: {
      agent_mode: 'new_once', approval_mode: 'edits', context: 'Review this run.',
    } }} />
  </MemoryRouter></QueryClientProvider>)
  expect(screen.queryByText('new_once')).not.toBeInTheDocument()
  expect(screen.queryByText('Default model')).not.toBeInTheDocument()
  await userEvent.hover(screen.getByRole('button', { name: 'New Agent' }))
  expect(screen.getByRole('tooltip')).toHaveTextContent('new_once')
  expect(screen.getByRole('tooltip')).toHaveTextContent('Default model')
  expect(screen.getByRole('tooltip')).toHaveTextContent('Permissionsedits')
})

it('uses the canonical agent label hierarchy and never shows a UUID prefix in the chip', async () => {
  vi.mocked(referencesApi.resolve).mockResolvedValue({
    status: 'available',
    label: 'Agent 2',
    target: { type: 'agent', id: '493262bb-3d8d-4438-8d84-50bcf06a395e' },
    session_id: 'session-b',
    run_id: null,
    node_id: null,
  })
  mockUseSessionTranscript.mockReturnValue({
    data: { ordinal: 2, display_name: 'Agent 2', starter_preview: 'Inspect loss spike' },
  })
  const { unmount } = render(
    <QueryClientProvider client={new QueryClient()}>
      <MemoryRouter initialEntries={['/app/labs/lab-a']}>
        <Routes>
          <Route
            path="/app/labs/:labId"
            element={<GateAgentReference agentId="493262bb-3d8d-4438-8d84-50bcf06a395e" sourceRunId="run-a" sourceGateId="gate-a" />}
          />
        </Routes>
      </MemoryRouter>
    </QueryClientProvider>,
  )
  expect(await screen.findByRole('link', { name: '2. Inspect loss spike' })).toBeInTheDocument()
  unmount()

  vi.mocked(referencesApi.resolve).mockResolvedValue({
    status: 'unavailable',
    label: '',
    target: { type: 'agent', id: '493262bb-3d8d-4438-8d84-50bcf06a395e' },
    session_id: null,
    run_id: null,
    node_id: null,
  })
  mockUseSessionTranscript.mockReturnValue({ data: undefined })
  render(
    <QueryClientProvider client={new QueryClient()}>
      <MemoryRouter initialEntries={['/app/labs/lab-a']}>
        <Routes>
          <Route
            path="/app/labs/:labId"
            element={<GateAgentReference agentId="493262bb-3d8d-4438-8d84-50bcf06a395e" sourceRunId="run-a" sourceGateId="gate-a" />}
          />
        </Routes>
      </MemoryRouter>
    </QueryClientProvider>,
  )
  expect(screen.getByRole('button', { name: 'Agent' })).toBeInTheDocument()
  expect(screen.queryByText(/493262bb/)).not.toBeInTheDocument()
})
