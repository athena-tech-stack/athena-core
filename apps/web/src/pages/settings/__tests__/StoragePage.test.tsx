import { beforeEach, describe, expect, it, vi } from 'vitest'
import { render, screen } from '@testing-library/react'

import StoragePage from '../StoragePage'

type TeamSummary = {
  id: string
  name: string
  slug: string
  role: 'admin' | 'member'
  role_name: string
  is_selected: boolean
  max_seats: number | null
  occupied_seats: number
  created_at: string
}

const activeAdminTeam: TeamSummary = {
  id: 'team-1',
  name: 'Core Team',
  slug: 'core-team',
  role: 'admin',
  role_name: 'admin',
  is_selected: true,
  max_seats: 5,
  occupied_seats: 1,
  created_at: '2024-01-01T00:00:00Z',
}

const activeMemberTeam: TeamSummary = {
  ...activeAdminTeam,
  role: 'member',
  role_name: 'member',
}

const storageSummaryData = {
  billable_storage_bytes: 250,
  limit_bytes: 1000,
  usage_percent: 25,
  managed_artifact_bytes: 200,
  code_bundle_bytes: 50,
}

const storageBreakdownData = {
  labs: [
    {
      lab_id: 'lab-2',
      lab_name: 'Eval Pipeline',
      billable_storage_bytes: 80,
      managed_artifact_bytes: 60,
      code_bundle_bytes: 20,
      run_count: 0,
      event_count: 0,
      artifact_count: 1,
      execution_output_count: 0,
    },
    {
      lab_id: 'lab-1',
      lab_name: 'Vision Training',
      billable_storage_bytes: 200,
      managed_artifact_bytes: 120,
      code_bundle_bytes: 80,
      run_count: 1,
      event_count: 1,
      artifact_count: 2,
      execution_output_count: 3,
    },
  ],
}

const mockRefetchTeams = vi.fn()
const mockRefetchStorage = vi.fn()

type QueryFixture<T> = {
  data: T | undefined
  isLoading: boolean
  error: Error | null
  refetch: ReturnType<typeof vi.fn>
}

let mockTeamsReturn: QueryFixture<TeamSummary[]> = {
  data: [activeAdminTeam],
  isLoading: false,
  error: null,
  refetch: mockRefetchTeams,
}
let mockStorageSummaryReturn: QueryFixture<typeof storageSummaryData> = {
  data: storageSummaryData,
  isLoading: false,
  error: null,
  refetch: mockRefetchStorage,
}
const mockUseTeamStorageBreakdown = vi.fn()

vi.mock('@/api/hooks', () => ({
  useMyTeams: () => mockTeamsReturn,
}))

vi.mock('@/api/hooks/usage', () => ({
  useTeamStorageSummary: () => mockStorageSummaryReturn,
  useTeamStorageBreakdown: (...args: unknown[]) => mockUseTeamStorageBreakdown(...args),
}))

function renderComponent() {
  return render(<StoragePage />)
}

describe('StoragePage', () => {
  beforeEach(() => {
    vi.clearAllMocks()
    mockTeamsReturn = {
      data: [activeAdminTeam],
      isLoading: false,
      error: null,
      refetch: mockRefetchTeams,
    }
    mockStorageSummaryReturn = {
      data: storageSummaryData,
      isLoading: false,
      error: null,
      refetch: mockRefetchStorage,
    }
    mockUseTeamStorageBreakdown.mockReset()
    mockUseTeamStorageBreakdown.mockImplementation((enabled: boolean) => (
      enabled
        ? { data: storageBreakdownData, isLoading: false }
        : { data: undefined, isLoading: false }
    ))
  })

  it('renders team storage and an always-visible lab breakdown for admins', () => {
    renderComponent()

    expect(screen.getByText('Athena-managed storage')).toBeInTheDocument()
    expect(screen.getByText('250 B', { selector: 'span' })).toBeInTheDocument()
    expect(screen.queryByText('Total tracked')).not.toBeInTheDocument()
    expect(screen.queryByText('Operational')).not.toBeInTheDocument()
    expect(screen.getByText('Managed artifacts')).toBeInTheDocument()
    expect(screen.getByText('Managed artifacts').parentElement).toHaveTextContent('200 B')
    expect(screen.getByText('Code bundles')).toBeInTheDocument()
    expect(screen.getByText('50 B')).toBeInTheDocument()
    expect(screen.queryByText('Artifact metadata')).not.toBeInTheDocument()
    expect(screen.queryByText('Run metadata')).not.toBeInTheDocument()
    expect(screen.queryByText('Event log')).not.toBeInTheDocument()
    expect(screen.getByText('By Lab')).toBeInTheDocument()
    expect(screen.queryByRole('button', { name: /Breakdown by lab/i })).not.toBeInTheDocument()
    expect(mockUseTeamStorageBreakdown).toHaveBeenCalledWith(true, { enabled: true })

    const labNames = screen
      .getAllByText(/Vision Training|Eval Pipeline/)
      .map((node) => node.textContent)
    expect(labNames).toEqual(['Vision Training', 'Eval Pipeline'])
    expect(screen.getByText('Vision Training')).toHaveClass('text-xs')
    expect(screen.getByText('Vision Training')).not.toHaveClass('font-mono')
    expect(screen.getByText('Vision Training').parentElement).toHaveTextContent(
      'Vision Training1 runs · 1 events200 B',
    )
  })

  it('renders team storage for members', () => {
    mockTeamsReturn = { ...mockTeamsReturn, data: [activeMemberTeam] }

    renderComponent()

    expect(screen.getByText('Athena-managed storage')).toBeInTheDocument()
    expect(screen.getByText('250 B', { selector: 'span' })).toBeInTheDocument()
  })

  it('hides the lab breakdown when there are no lab rows', () => {
    mockUseTeamStorageBreakdown.mockReturnValue({
      data: { labs: [] },
      isLoading: false,
    })

    renderComponent()

    expect(screen.queryByText('By Lab')).not.toBeInTheDocument()
    expect(screen.queryByText('No lab storage yet.')).not.toBeInTheDocument()
  })

  it('keeps cached storage visible through a background refresh failure', () => {
    mockStorageSummaryReturn = {
      ...mockStorageSummaryReturn,
      error: new Error('storage refresh failed'),
    }

    renderComponent()

    expect(screen.getByText('250 B', { selector: 'span' })).toBeInTheDocument()
    expect(screen.queryByText('Unable to load storage data.')).not.toBeInTheDocument()
  })

  it('keeps known storage context visible during the initial storage read', () => {
    mockStorageSummaryReturn = {
      data: undefined,
      isLoading: true,
      error: null,
      refetch: mockRefetchStorage,
    }

    renderComponent()

    expect(screen.getByText('Athena-managed storage')).toBeInTheDocument()
    expect(screen.getByRole('status', { name: 'Loading' })).toBeInTheDocument()
    expect(screen.queryByText('Loading storage data…')).not.toBeInTheDocument()
  })

  it('does not project a failed initial storage read as empty storage', () => {
    mockStorageSummaryReturn = {
      data: undefined,
      isLoading: false,
      error: new Error('storage unavailable'),
      refetch: mockRefetchStorage,
    }

    renderComponent()

    expect(screen.getByText('Unable to load storage data.')).toBeInTheDocument()
    expect(screen.queryByText('0 B')).not.toBeInTheDocument()
  })

  it('does not fabricate an active team while team scope is unavailable', () => {
    mockTeamsReturn = {
      data: undefined,
      isLoading: false,
      error: new Error('teams unavailable'),
      refetch: mockRefetchTeams,
    }

    renderComponent()

    expect(screen.getByText('Unable to load storage.')).toBeInTheDocument()
    expect(screen.queryByText(/your active team/)).not.toBeInTheDocument()
  })
})
