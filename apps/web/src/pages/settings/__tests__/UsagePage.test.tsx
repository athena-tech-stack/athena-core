import { beforeEach, describe, expect, it, vi } from 'vitest'
import { render, screen } from '@testing-library/react'

import UsagePage from '../UsagePage'
import type { PersonalUsageResponse, TeamUsageResponse } from '@/api/hooks/usage'

type TeamSummary = {
  id: string
  name: string
  slug: string
  role: 'admin' | 'member'
  role_name: string
  capabilities: {
    can_view_team_usage: boolean
  }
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
  capabilities: { can_view_team_usage: true },
  is_selected: true,
  max_seats: 5,
  occupied_seats: 1,
  created_at: '2024-01-01T00:00:00Z',
}

const activeMemberTeam: TeamSummary = {
  ...activeAdminTeam,
  role: 'member',
  role_name: 'member',
  capabilities: { can_view_team_usage: false },
}

const teamUsageData: TeamUsageResponse = {
  total_cost_usd: 12.34,
  items: [
    {
      date: '2026-06-17T00:00:00Z',
      model: 'claude-sonnet-4-6',
      input_tokens: 1000,
      output_tokens: 250,
      cost_usd: 1.234,
      connection_scope: 'installation',
    },
  ],
  by_member: [
    { user_id: 'user-1', email: 'owner@example.com', cost_usd: 1.234, count: 1 },
  ],
  by_model: [
    { model: 'claude-sonnet-4-6', cost_usd: 1.234, count: 1 },
  ],
  by_lab: [
    { lab_id: 'lab-1', lab_name: 'Research', cost_usd: 1.0, count: 1 },
    { lab_id: null, lab_name: null, cost_usd: 0.234, count: 1 },
  ],
}

const personalUsageData: PersonalUsageResponse = {
  total_cost_usd: 1.23,
  items: [
    {
      date: '2026-06-17T00:00:00Z',
      model: 'gpt-5.4-mini',
      input_tokens: 500,
      output_tokens: 100,
      cost_usd: 0.123,
      connection_scope: 'installation',
    },
  ],
}

const mockRefetchTeams = vi.fn()
const mockRefetchTeamUsage = vi.fn()
const mockRefetchPersonalUsage = vi.fn()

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
let mockTeamUsageReturn: QueryFixture<TeamUsageResponse> = {
  data: teamUsageData,
  isLoading: false,
  error: null,
  refetch: mockRefetchTeamUsage,
}
let mockPersonalUsageReturn: QueryFixture<PersonalUsageResponse> = {
  data: personalUsageData,
  isLoading: false,
  error: null,
  refetch: mockRefetchPersonalUsage,
}

vi.mock('@product/surfaces/settings', () => ({
  SettingsCreditsSection: () => null,
  SettingsStorageSection: () => null,
}))

vi.mock('@/api/hooks', () => ({
  useMyTeams: () => mockTeamsReturn,
}))

vi.mock('@/api/hooks/usage', () => ({
  useTeamUsage: () => mockTeamUsageReturn,
  usePersonalUsage: () => mockPersonalUsageReturn,
}))

function renderComponent() {
  return render(<UsagePage />)
}

describe('UsagePage', () => {
  beforeEach(() => {
    vi.clearAllMocks()
    mockTeamsReturn = {
      data: [activeAdminTeam],
      isLoading: false,
      error: null,
      refetch: mockRefetchTeams,
    }
    mockTeamUsageReturn = {
      data: teamUsageData,
      isLoading: false,
      error: null,
      refetch: mockRefetchTeamUsage,
    }
    mockPersonalUsageReturn = {
      data: personalUsageData,
      isLoading: false,
      error: null,
      refetch: mockRefetchPersonalUsage,
    }
  })

  it('renders team token usage for admins', () => {
    renderComponent()

    expect(screen.getByRole('tab', { name: 'Inference' })).toHaveAttribute('aria-selected', 'true')
    expect(screen.getByText('By Lab')).toBeInTheDocument()
    expect(screen.getByText('Research')).toBeInTheDocument()
    expect(screen.getByText('Unattributed')).toBeInTheDocument()
    expect(screen.getByText('By Member')).toBeInTheDocument()
    expect(screen.getByText('owner@example.com').parentElement).toHaveTextContent('1 calls')
    expect(screen.getByText('$12.34')).toBeInTheDocument()
  })

  it('renders personal token usage to members', () => {
    mockTeamsReturn = { ...mockTeamsReturn, data: [activeMemberTeam] }

    renderComponent()

    expect(screen.getByText((_, node) => node?.textContent === 'Attributed to Core Team')).toBeInTheDocument()
    expect(screen.queryByText('By Member')).not.toBeInTheDocument()
  })

  it('renders team-connection usage as unpriced instead of zero cost', () => {
    mockTeamUsageReturn = {
      data: {
        ...teamUsageData,
        items: [{
          ...teamUsageData.items[0],
          cost_usd: null,
          connection_scope: 'team' as const,
        }],
        by_member: [
          { user_id: 'user-1', email: 'owner@example.com', cost_usd: null, count: 1 },
        ],
        by_model: [
          { model: 'claude-sonnet-4-6', cost_usd: null, count: 1 },
        ],
        by_lab: [
          { lab_id: 'lab-1', lab_name: 'Research', cost_usd: null, count: 1 },
        ],
      },
      isLoading: false,
      error: null,
      refetch: mockRefetchTeamUsage,
    }

    renderComponent()

    expect(screen.getByText('team')).toBeInTheDocument()
    expect(screen.getAllByText('—')).toHaveLength(4)
    expect(screen.queryByText('$0.0000')).not.toBeInTheDocument()
  })

  it('keeps cached usage visible through a background refresh failure', () => {
    mockTeamUsageReturn = {
      ...mockTeamUsageReturn,
      error: new Error('usage refresh failed'),
    }

    renderComponent()

    expect(screen.getByText('$12.34')).toBeInTheDocument()
    expect(screen.queryByText('Unable to load usage data.')).not.toBeInTheDocument()
  })

  it('keeps known usage context visible during the initial usage read', () => {
    mockTeamUsageReturn = {
      data: undefined,
      isLoading: true,
      error: null,
      refetch: mockRefetchTeamUsage,
    }

    renderComponent()

    expect(screen.getByRole('heading', { name: 'Usage' })).toBeInTheDocument()
    expect(screen.getByRole('button', { name: '30 days' })).toBeInTheDocument()
    expect(screen.getByRole('status', { name: 'Loading' })).toBeInTheDocument()
    expect(screen.queryByText('Loading usage data…')).not.toBeInTheDocument()
  })

  it('does not project a failed initial usage read as no usage', () => {
    mockTeamUsageReturn = {
      data: undefined,
      isLoading: false,
      error: new Error('usage unavailable'),
      refetch: mockRefetchTeamUsage,
    }

    renderComponent()

    expect(screen.getByText('Unable to load usage data.')).toBeInTheDocument()
    expect(screen.queryByText(/No usage/)).not.toBeInTheDocument()
  })

  it('does not choose a personal usage view before team scope resolves', () => {
    mockTeamsReturn = {
      data: undefined,
      isLoading: false,
      error: new Error('teams unavailable'),
      refetch: mockRefetchTeams,
    }

    renderComponent()

    expect(screen.getByText('Unable to load usage.')).toBeInTheDocument()
    expect(screen.queryByText('Your Usage')).not.toBeInTheDocument()
  })

  it('labels the call table when capped at the latest 500 calls', () => {
    mockTeamUsageReturn = {
      ...mockTeamUsageReturn,
      data: {
        ...teamUsageData,
        items: Array.from({ length: 500 }, () => teamUsageData.items[0]),
      },
    }

    renderComponent()

    expect(screen.getByText('Showing 1-20 of 500 (latest)')).toBeInTheDocument()
  })
})
