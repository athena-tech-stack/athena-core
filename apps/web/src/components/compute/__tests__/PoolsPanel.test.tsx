import { fireEvent, render, screen, waitFor, within } from '@testing-library/react'
import { useState } from 'react'
import { afterEach, describe, expect, it, vi } from 'vitest'

import { PoolsPanel } from '../PoolsPanel'
import { ApiError } from '@/api/client'
import type {
  ComputeEndpoint,
  ComputeEndpointBackend,
  ComputePool,
  ComputeSummary,
} from '@/types'

const useComputeSummaryMock = vi.fn()
const poolRetirementReadinessRefetchMock = vi.fn()
const useComputePoolRetirementReadinessMock = vi.fn(() => ({
  data: {
    can_retire: true,
    active_or_queued_attempt_count: 0,
    active_endpoint_count: 0,
  },
  isLoading: false,
  refetch: poolRetirementReadinessRefetchMock,
}))
const deletePoolMutateAsyncMock = vi.fn()
const useDeleteComputePoolMock = vi.fn(() => ({
  mutateAsync: deletePoolMutateAsyncMock,
  isPending: false,
}))
vi.mock('@/api/hooks/compute', () => ({
  useComputeSummary: (...args: unknown[]) => useComputeSummaryMock(...args),
  useComputePoolRetirementReadiness: (...args: unknown[]) =>
    useComputePoolRetirementReadinessMock(...args),
  useDeleteComputePool: (...args: unknown[]) => useDeleteComputePoolMock(...args),
}))

function buildBackend(
  overrides: Partial<ComputeEndpointBackend> = {},
): ComputeEndpointBackend {
  return {
    id: 'backend-1',
    backend: 'docker',
    status: 'live',
    limit: null,
    active_count: 0,
    running_attempts: [],
    ...overrides,
  }
}

function buildEndpoint(overrides: Partial<ComputeEndpoint> = {}): ComputeEndpoint {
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
    limit: 4,
    active_count: 2,
    claim_budget: 2,
    connection_generation: 1,
    last_heartbeat_at: new Date().toISOString(),
    created_at: new Date().toISOString(),
    backends: [buildBackend({ active_count: 2 })],
    running_attempts: [],
    ...overrides,
  }
}

function buildPool(overrides: Partial<ComputePool> = {}): ComputePool {
  return {
    id: 'pool-1',
    scope: 'personal',
    name: 'default',
    owner_user_id: 'user-1',
    connected_authoring_daemon_count: 0,
    status: 'live',
    slots: { limit: 4, claim_budget: 2, active_count: 2 },
    waiting_count: 0,
    endpoints: [buildEndpoint()],
    ...overrides,
  }
}

function buildSummary(pools: ComputePool[]): ComputeSummary {
  return {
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
}

function mockSummary(summary: ComputeSummary) {
  useComputeSummaryMock.mockReturnValue({
    data: summary,
    isLoading: false,
    isError: false,
    refetch: vi.fn(),
  })
}

function Harness({ highlightedIdentityId = null }: { highlightedIdentityId?: string | null }) {
  const [selectedEndpointId, setSelectedEndpointId] = useState<string | null>(null)
  return (
    <PoolsPanel
      labId="lab-1"
      selectedEndpointId={selectedEndpointId}
      highlightedIdentityId={highlightedIdentityId}
      onSelectEndpoint={(endpointId) => setSelectedEndpointId((current) => (
        current === endpointId ? null : endpointId
      ))}
    />
  )
}

function endpointCard(name = /compute endpoint gpu-runner/i) {
  return screen.getByRole('button', { name })
}

describe('PoolsPanel', () => {
  afterEach(() => vi.clearAllMocks())

  it('shows compact active capacity in the pool card header', () => {
    mockSummary(buildSummary([buildPool()]))
    render(<Harness />)

    expect(screen.getByText('Pools')).toBeInTheDocument()
    expect(screen.getByText('personal / default')).toBeInTheDocument()
    expect(screen.getByText('active 2/4')).toBeInTheDocument()
    expect(screen.queryByText('0 connected')).not.toBeInTheDocument()
  })

  it('shows authoring connectivity independently from runtime capacity tiles', () => {
    mockSummary(buildSummary([buildPool({
      slots: { limit: 1, claim_budget: 1, active_count: 0 },
      connected_authoring_daemon_count: 1,
      endpoints: [
        buildEndpoint({
          id: 'authoring-endpoint',
          kind: 'daemon',
          name: 'authoring-sync',
          limit: 0,
          claim_budget: 0,
          backends: [],
        }),
        buildEndpoint({
          id: 'docker-endpoint',
          name: 'docker-runner',
          limit: 1,
          claim_budget: 1,
          active_count: 0,
          backends: [buildBackend({ backend: 'docker' })],
        }),
      ],
    })]))
    render(<Harness />)

    expect(screen.getByText('active 0/1')).toBeInTheDocument()
    expect(screen.getByText('1 connected')).toBeInTheDocument()
    expect(screen.queryByRole('button', { name: /compute endpoint authoring-sync/i })).not.toBeInTheDocument()
    expect(endpointCard(/compute endpoint docker-runner/i)).toHaveTextContent('docker')
  })

  it('renders one tile per endpoint with every backend inside it', () => {
    const endpoint = buildEndpoint({
      backends: [
        buildBackend({ id: 'docker', backend: 'docker', active_count: 1, limit: 2 }),
        buildBackend({ id: 'k8s', backend: 'kubernetes', active_count: 1, limit: 3 }),
      ],
    })
    mockSummary(buildSummary([buildPool({ endpoints: [endpoint] })]))
    render(<Harness />)

    expect(screen.getAllByRole('button', { name: /compute endpoint gpu-runner/i })).toHaveLength(1)
    const card = endpointCard()
    expect(card).toHaveTextContent('docker')
    expect(card).toHaveTextContent('kubernetes')
    expect(card).toHaveTextContent('2/4')
    expect(card).toHaveTextContent('1/2')
    expect(card).toHaveTextContent('1/3')
    expect(card).not.toHaveTextContent('active 2/4')
    expect(card).toHaveTextContent('gpu-fleet')
  })

  it('does not turn backend limits into endpoint or pool capacity', () => {
    const endpoint = buildEndpoint({
      limit: 4,
      claim_budget: 4,
      active_count: 0,
      backends: [
        buildBackend({ id: 'docker', backend: 'docker', limit: 4 }),
        buildBackend({ id: 'k8s', backend: 'kubernetes', limit: 4 }),
      ],
    })
    mockSummary(buildSummary([
      buildPool({
        endpoints: [endpoint],
        slots: { limit: 4, claim_budget: 4, active_count: 0 },
      }),
    ]))
    render(<Harness />)

    expect(screen.getByText('active 0/4')).toBeInTheDocument()
    expect(screen.getAllByText('0/4')).toHaveLength(3)
    expect(screen.queryByText(/available 8/)).not.toBeInTheDocument()
  })

  it('labels an identity-less daemon endpoint as athena sync capacity', () => {
    mockSummary(buildSummary([buildPool({
      endpoints: [buildEndpoint({
        kind: 'daemon',
        name: 'my-macbook',
        compute_identity_id: null,
        compute_identity_name: null,
        enrolled_by_user_id: 'user-1',
        backends: [buildBackend({ backend: 'process' })],
      })],
    })]))
    render(<Harness />)

    const card = endpointCard(/compute endpoint my-macbook/i)
    expect(card).toHaveTextContent('process')
    expect(card).toHaveTextContent('via athena sync')
  })

  it('still renders an endpoint that has not advertised a backend yet', () => {
    mockSummary(buildSummary([buildPool({ endpoints: [buildEndpoint({ backends: [] })] })]))
    render(<Harness />)

    expect(endpointCard()).toBeInTheDocument()
  })

  it('shows last-seen state for a disconnected endpoint', () => {
    const lastSeen = new Date(Date.now() - 5 * 60_000).toISOString()
    mockSummary(buildSummary([buildPool({
      status: 'disconnected',
      slots: { limit: null, claim_budget: null, active_count: 0 },
      endpoints: [buildEndpoint({
        status: 'disconnected',
        active_count: 0,
        claim_budget: 0,
        last_heartbeat_at: lastSeen,
      })],
    })]))
    render(<Harness />)

    expect(screen.getByText(/last seen 5m ago/)).toBeInTheDocument()
    expect(screen.getByText('active 0/∞')).toBeInTheDocument()
  })

  it('collapses an empty pool to its existing card boundary', () => {
    mockSummary(buildSummary([buildPool({
      scope: 'lab',
      name: 'gpu',
      endpoints: [],
      status: 'disconnected',
      slots: { limit: null, claim_budget: null, active_count: 0 },
    })]))
    render(<Harness />)

    expect(screen.getByText('lab / gpu')).toBeInTheDocument()
    expect(screen.queryByRole('button', { name: /compute endpoint/i })).not.toBeInTheDocument()
  })

  it('directs an empty pool list to identity-led named pool creation', () => {
    mockSummary(buildSummary([]))
    render(<Harness />)

    expect(screen.getByText('No active compute pools — create an identity to make a named pool.'))
      .toBeInTheDocument()
  })

  it('does not project a failed compute read as an empty pool list', () => {
    const refetch = vi.fn()
    useComputeSummaryMock.mockReturnValue({
      data: undefined,
      isLoading: false,
      isError: true,
      refetch,
    })
    render(<Harness />)

    expect(screen.getByRole('alert')).toHaveTextContent('Unable to load compute pools.')
    expect(screen.queryByText(/No active compute pools/)).not.toBeInTheDocument()
    fireEvent.click(screen.getByRole('button', { name: 'Retry' }))
    expect(refetch).toHaveBeenCalledOnce()
  })

  it('keeps the last compute snapshot visible when polling fails', () => {
    const summary = buildSummary([buildPool()])
    useComputeSummaryMock.mockReturnValue({
      data: summary,
      isLoading: false,
      isError: true,
      refetch: vi.fn(),
    })
    render(<Harness />)

    expect(screen.getByText('personal / default')).toBeInTheDocument()
    expect(screen.queryByRole('alert')).not.toBeInTheDocument()
  })

  it('confirms before deleting a pool', async () => {
    deletePoolMutateAsyncMock.mockResolvedValue(undefined)
    mockSummary(buildSummary([buildPool()]))
    render(<Harness />)

    fireEvent.click(screen.getByRole('button', { name: 'Delete pool personal / default' }))

    const dialog = screen.getByRole('alertdialog', { name: 'Delete pool?' })
    expect(within(dialog).getByText('This permanently deletes the pool. Existing runs are unchanged.'))
      .toBeInTheDocument()
    expect(within(dialog).getByText('personal / default')).toBeInTheDocument()
    fireEvent.click(within(dialog).getByRole('button', { name: 'Delete pool' }))

    await waitFor(() => {
      expect(deletePoolMutateAsyncMock).toHaveBeenCalledWith('pool-1')
    })
  })

  it('blocks deletion until work and attached capacity are removed', () => {
    useComputePoolRetirementReadinessMock
      .mockReturnValueOnce({
        data: {
          can_retire: true,
          active_or_queued_attempt_count: 0,
          active_endpoint_count: 0,
        },
        isLoading: false,
        refetch: poolRetirementReadinessRefetchMock,
      })
      .mockReturnValueOnce({
      data: {
        can_retire: false,
        active_or_queued_attempt_count: 1,
        active_endpoint_count: 1,
      },
      isLoading: false,
      refetch: poolRetirementReadinessRefetchMock,
      })
    mockSummary(buildSummary([buildPool()]))
    render(<Harness />)

    fireEvent.click(screen.getByRole('button', { name: 'Delete pool personal / default' }))

    const dialog = screen.getByRole('alertdialog', { name: 'Delete pool?' })
    expect(within(dialog).getByText('personal / default')).toBeInTheDocument()
    expect(within(dialog).getByText('Finish or cancel 1 active or queued attempt.'))
      .toBeInTheDocument()
    expect(within(dialog).getByText('Stop 1 connected compute endpoint first.'))
      .toBeInTheDocument()
    expect(within(dialog).getByRole('button', { name: 'Delete pool' })).toBeDisabled()
  })

  it('keeps the confirmation open with the server conflict detail', async () => {
    deletePoolMutateAsyncMock.mockRejectedValue(new ApiError(409, 'Conflict', {
      failure: {
        kind: 'failed_precondition',
        code: 'compute_pool_in_use',
        message: 'Compute pool has 1 active or queued attempt',
        retryable: false,
        certainty: 'known',
      },
    }))
    mockSummary(buildSummary([buildPool()]))
    render(<Harness />)

    fireEvent.click(screen.getByRole('button', { name: 'Delete pool personal / default' }))
    const dialog = screen.getByRole('alertdialog', { name: 'Delete pool?' })
    fireEvent.click(within(dialog).getByRole('button', { name: 'Delete pool' }))

    expect(await within(dialog).findByText('Compute pool has 1 active or queued attempt'))
      .toBeInTheDocument()
  })

  it('does not highlight identity-less endpoints when no identity is selected', () => {
    mockSummary(buildSummary([buildPool({
      endpoints: [buildEndpoint({
        compute_identity_id: null,
        compute_identity_name: null,
      })],
    })]))
    render(<Harness />)

    expect(endpointCard()).not.toHaveClass('border-athena-500/30')
  })

  it('selects one endpoint at a time and highlights all endpoints for a selected identity', () => {
    mockSummary(buildSummary([buildPool()]))
    const { rerender } = render(<Harness />)
    const card = endpointCard()

    fireEvent.click(card)
    expect(card).toHaveAttribute('aria-pressed', 'true')
    fireEvent.click(card)
    expect(card).toHaveAttribute('aria-pressed', 'false')

    rerender(<Harness highlightedIdentityId="identity-1" />)
    expect(endpointCard()).toHaveClass('border-athena-500/30')
  })
})
