import { fireEvent, render, screen } from '@testing-library/react'
import { MemoryRouter } from 'react-router-dom'
import { afterEach, describe, expect, it, vi } from 'vitest'

import { SelectedEndpointRuns } from '../SelectedEndpointRuns'
import type {
  ComputeEndpoint,
  ComputeEndpointBackend,
  ComputePool,
  ComputeRunningAttempt,
  ComputeSummary,
} from '@/types'

const useComputeSummaryMock = vi.fn()
vi.mock('@/api/hooks/compute', () => ({
  useComputeSummary: (...args: unknown[]) => useComputeSummaryMock(...args),
}))

function buildAttempt(overrides: Partial<ComputeRunningAttempt> = {}): ComputeRunningAttempt {
  return {
    run_id: 'run-1',
    run_number: 7,
    run_name: 'train-vae',
    node_id: 'train',
    started_at: new Date(Date.now() - 5 * 60_000).toISOString(),
    ...overrides,
  }
}

function backend(): ComputeEndpointBackend {
  return {
    id: 'backend-1',
    backend: 'docker',
    status: 'live',
    limit: null,
    active_count: 0,
    running_attempts: [],
  }
}

function endpoint(overrides: Partial<ComputeEndpoint> = {}): ComputeEndpoint {
  return {
    id: 'endpoint-1',
    lab_id: 'lab-1',
    pool_id: 'pool-1',
    compute_identity_id: 'identity-1',
    compute_identity_name: 'gpu-fleet',
    enrolled_by_user_id: null,
    kind: 'runner',
    name: 'gpu-runner',
    status: 'live',
    limit: 2,
    active_count: 0,
    claim_budget: 2,
    connection_generation: 1,
    last_heartbeat_at: new Date().toISOString(),
    created_at: new Date().toISOString(),
    backends: [backend()],
    running_attempts: [],
    ...overrides,
  }
}

function pool(endpointValue = endpoint()): ComputePool {
  return {
    id: 'pool-1',
    scope: 'personal',
    name: 'default',
    owner_user_id: 'user-1',
    connected_authoring_daemon_count: 0,
    status: 'live',
    slots: { limit: 2, claim_budget: 2, active_count: 0 },
    waiting_count: 0,
    endpoints: [endpointValue],
  }
}

function mockSummary(pools: ComputePool[]) {
  const summary: ComputeSummary = {
    pools,
    waiting_runs: [],
    waiting_runs_total: 0,
    waiting_runs_truncated: false,
    freshness: {
      live_threshold_seconds: 30,
      offline_retention_seconds: 120,
      computed_at: new Date().toISOString(),
    },
  }
  useComputeSummaryMock.mockReturnValue({
    data: summary,
    isLoading: false,
    isError: false,
    refetch: vi.fn(),
  })
}

function renderSection({
  selectedEndpointId = null,
  onBuildWorkflow,
}: {
  selectedEndpointId?: string | null
  onBuildWorkflow?: () => void
} = {}) {
  return render(
    <MemoryRouter>
      <SelectedEndpointRuns
        labId="lab-1"
        selectedEndpointId={selectedEndpointId}
        onBuildWorkflow={onBuildWorkflow}
      />
    </MemoryRouter>,
  )
}

describe('SelectedEndpointRuns', () => {
  afterEach(() => vi.clearAllMocks())

  it('prompts for an endpoint while nothing is selected', () => {
    mockSummary([pool()])
    renderSection()

    expect(screen.getByRole('heading', { name: 'Current Runs' })).toBeInTheDocument()
    expect(screen.getByText('Select a compute endpoint to inspect its active runs.')).toBeInTheDocument()
    expect(screen.getByText('No endpoint selected')).toBeInTheDocument()
  })

  it('uses the endpoint name and endpoint aggregate attempts', () => {
    mockSummary([pool(endpoint({ running_attempts: [buildAttempt()] }))])
    renderSection({ selectedEndpointId: 'endpoint-1' })

    expect(screen.getByRole('heading', { name: 'Current gpu-runner Runs' })).toBeInTheDocument()
    expect(screen.getByText('Runs currently assigned to the selected compute endpoint.')).toBeInTheDocument()
    const row = screen.getByRole('link')
    expect(row).toHaveAttribute(
      'href',
      '/app/labs/lab-1?tab=runsView&runFilter=all&runId=run-1',
    )
    expect(row).toHaveTextContent('train-vae')
  })

  it('shows the endpoint-specific idle state and build action', () => {
    const onBuildWorkflow = vi.fn()
    mockSummary([pool()])
    renderSection({ selectedEndpointId: 'endpoint-1', onBuildWorkflow })

    expect(screen.getByText('This compute endpoint has no active runs.')).toBeInTheDocument()
    fireEvent.click(screen.getByRole('button', { name: /Build a workflow/ }))
    expect(onBuildWorkflow).toHaveBeenCalledTimes(1)
  })

  it('falls back to the endpoint prompt when a selection goes stale', () => {
    mockSummary([pool()])
    renderSection({ selectedEndpointId: 'missing-endpoint' })

    expect(screen.getByText('No endpoint selected')).toBeInTheDocument()
  })

  it('does not clear a selected endpoint when its first compute read fails', () => {
    const refetch = vi.fn()
    useComputeSummaryMock.mockReturnValue({
      data: undefined,
      isLoading: false,
      isError: true,
      refetch,
    })

    renderSection({ selectedEndpointId: 'endpoint-1' })

    expect(screen.getByRole('alert')).toHaveTextContent('Unable to load compute runs.')
    expect(screen.queryByText('No endpoint selected')).not.toBeInTheDocument()
    fireEvent.click(screen.getByRole('button', { name: 'Retry' }))
    expect(refetch).toHaveBeenCalledOnce()
  })
})
