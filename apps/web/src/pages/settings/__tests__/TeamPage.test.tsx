import { beforeEach, describe, expect, it, vi } from 'vitest'
import { render, screen } from '@testing-library/react'
import userEvent from '@testing-library/user-event'

import TeamPage from '../TeamPage'

// Team fixtures below use Core's billing and seat-limit surfaces.
vi.mock('@product/surfaces/teamBilling', () => import('@/core/surfaces/teamBilling'))
vi.mock('@product/surfaces/teamLimitMessages', () => import('@/core/surfaces/teamLimitMessages'))

const mockCreateInvite = vi.fn()
const mockRevokeInvite = vi.fn()
const mockRemoveMember = vi.fn()
const mockSelectTeam = vi.fn()
const mockUseTeamInvites = vi.fn()
const mockUpdateMemberRole = vi.fn()

vi.mock('@/api/hooks/rbac', () => ({
  useTeamRoles: () => ({
    data: {
      built_in_roles: [
        { role: 'admin', name: 'admin', description: 'Team admin', actions: ['team.view', 'team.roles.manage'] },
        { role: 'member', name: 'member', description: 'Team member', actions: ['team.view'] },
      ],
      custom_roles: [],
      action_catalog: [
        { id: 'team.view', group: 'Team', label: 'View team', is_read_only: true },
        { id: 'team.roles.manage', group: 'Team', label: 'Manage custom team roles', is_read_only: false },
      ],
    },
    isPending: false,
    isError: false,
    refetch: vi.fn(),
  }),
  useCreateTeamRole: () => ({ mutateAsync: vi.fn(), isPending: false }),
  useUpdateTeamRole: () => ({ mutateAsync: vi.fn(), isPending: false }),
  useDeleteTeamRole: () => ({ mutateAsync: vi.fn(), isPending: false }),
  useUpdateTeamMemberRole: () => ({ mutate: mockUpdateMemberRole, isPending: false }),
}))

vi.mock('@/config/productEntry', () => ({
  ATHENA_APP_ENTRY: 'core',
  PRODUCT_OVERLAY_SURFACES_ENABLED: false,
  isCoreProduct: () => true,
  isProductOverlayEntry: () => false,
  hasProductOverlaySurfaces: () => false,
}))

type TeamSummary = {
  id: string
  name: string
  slug: string
  role: 'admin' | 'member'
  role_name: string
  capabilities: {
    can_list_invites: boolean
    can_manage_members: boolean
    can_manage_invites: boolean
  }
  is_selected: boolean
  max_seats: number | null
  occupied_seats: number
  created_at: string
}

type TeamMemberSummary = {
  id: string
  team_id: string
  user_id: string
  user_email: string
  user_display_name: string
  role: string
  created_at: string
}

type TeamInviteSummary = {
  id: string
  email: string
  role: string
  status: string
  expires_at: string
}

const defaultTeams = {
  data: [
    {
      id: 'team-1',
      name: 'Test Team',
      slug: 'test-team',
      role: 'admin',
      role_name: 'admin',
      capabilities: {
        can_list_invites: true,
        can_manage_members: true,
        can_manage_invites: true,
      },
      is_selected: true,
      max_seats: 5,
      occupied_seats: 1,
      created_at: '2024-01-01T00:00:00Z',
    },
  ],
  isLoading: false,
} satisfies { data: TeamSummary[]; isLoading: boolean }

const defaultMembers = {
  data: [
    {
      id: 'member-1',
      team_id: 'team-1',
      user_id: 'user-1',
      user_email: 'user@example.com',
      user_display_name: 'Test User',
      role: 'admin',
      created_at: '2024-01-01T00:00:00Z',
    },
  ],
  isLoading: false,
} satisfies { data: TeamMemberSummary[]; isLoading: boolean }

const defaultInvites = {
  data: [] as TeamInviteSummary[],
} satisfies { data: TeamInviteSummary[] }

let mockTeamsReturn: { data: TeamSummary[] | undefined; isLoading: boolean } = { ...defaultTeams }
let mockMembersReturn: { data: TeamMemberSummary[] | undefined; isLoading: boolean } = { ...defaultMembers }
let mockInvitesReturn: { data: TeamInviteSummary[] | undefined } = { ...defaultInvites }
let mockCurrentUserReturn = {
  data: {
    id: 'user-1',
    display_name: 'Test User',
    email: 'user@example.com',
    selected_team_id: 'team-1',
  },
}

vi.mock('@/api/hooks', () => ({
  useMyTeams: () => mockTeamsReturn,
  useSelectTeam: () => ({
    mutate: mockSelectTeam,
    isPending: false,
  }),
  useTeamMembers: () => mockMembersReturn,
  useTeamInvites: (...args: unknown[]) => {
    mockUseTeamInvites(...args)
    return mockInvitesReturn
  },
  useCreateInvite: () => ({
    mutate: mockCreateInvite,
    isPending: false,
  }),
  useRevokeInvite: () => ({
    mutate: mockRevokeInvite,
    isPending: false,
  }),
  useRemoveTeamMember: () => ({
    mutate: mockRemoveMember,
    isPending: false,
  }),
  useCurrentUser: () => mockCurrentUserReturn,
}))

function renderComponent() {
  return render(<TeamPage />)
}

describe('TeamPage', () => {
  beforeEach(() => {
    vi.clearAllMocks()
    mockTeamsReturn = { ...defaultTeams }
    mockMembersReturn = { ...defaultMembers }
    mockInvitesReturn = { ...defaultInvites }
    mockCurrentUserReturn = {
      data: {
        id: 'user-1',
        display_name: 'Test User',
        email: 'user@example.com',
        selected_team_id: 'team-1',
      },
    }
    mockSelectTeam.mockReset()
    mockUseTeamInvites.mockReset()
  })

  it('renders a single active team card with seat usage', () => {
    renderComponent()

    expect(screen.getByRole('button', { name: /Test Team/i })).toHaveAttribute('aria-pressed', 'true')
    expect(screen.getByText(/1 \/ 5 seats used/i)).toBeInTheDocument()
    expect(screen.getAllByText(/admin/i).length).toBeGreaterThan(0)
  })

  it('renders unlimited seat usage when subscription max_seats is null', () => {
    mockTeamsReturn = {
      data: [
        {
          ...defaultTeams.data[0],
          role: 'admin',
          is_selected: true,
          max_seats: null,
          occupied_seats: 7,
        },
      ],
      isLoading: false,
    }
    mockMembersReturn = {
      data: Array.from({ length: 7 }, (_, index) => ({
        ...defaultMembers.data[0],
        id: `member-${index + 1}`,
        user_id: `user-${index + 1}`,
        user_email: `user-${index + 1}@example.com`,
      })),
      isLoading: false,
    }

    renderComponent()

    const teamCard = screen.getByRole('button', { name: /Test Team/i })
    expect(teamCard).toHaveTextContent('7 / Unlimited seats used')
    expect(screen.queryByText(/Seat limit reached/)).not.toBeInTheDocument()
  })

  it('renders core deployment copy when the active team is at its seat limit', () => {
    mockTeamsReturn = {
      data: [
        {
          ...defaultTeams.data[0],
          max_seats: 1,
        },
      ],
      isLoading: false,
    }

    renderComponent()

    expect(screen.getByText(
      'Seat limit reached (1). Increase the deployment or team limit to invite more members.',
    )).toBeInTheDocument()
    expect(screen.getByRole('button', { name: 'Send Invite' })).toBeDisabled()
  })

  it('does not fabricate seat usage when team details are unavailable', () => {
    mockTeamsReturn = {
      data: [
        {
          ...defaultTeams.data[0],
          name: 'Your Team',
          max_seats: 5,
        },
      ],
      isLoading: false,
    }
    mockMembersReturn = { data: undefined, isLoading: false }
    mockInvitesReturn = { data: undefined }

    renderComponent()

    expect(screen.getByText('Unable to load team details.')).toBeInTheDocument()
    expect(screen.queryByText(/seats used/i)).not.toBeInTheDocument()
  })

  it('activates another team when its card is selected', async () => {
    const user = userEvent.setup()
    mockTeamsReturn = {
      data: [
        {
          ...defaultTeams.data[0],
          is_selected: true,
        },
        {
          id: 'team-2',
          name: 'Personal Team',
          slug: 'personal-team',
          role: 'admin',
          capabilities: {
            can_list_invites: true,
            can_manage_members: true,
            can_manage_invites: true,
          },
          is_selected: false,
          max_seats: 1,
          occupied_seats: 1,
          created_at: '2024-01-02T00:00:00Z',
        },
      ],
      isLoading: false,
    }

    renderComponent()

    await user.click(screen.getByRole('button', { name: /Personal Team/i }))

    expect(mockSelectTeam).toHaveBeenCalledWith('team-2', {
      onError: expect.any(Function),
    })
  })

  it('lets an admin remove another member from their personal team', () => {
    mockCurrentUserReturn = {
      data: {
        id: 'user-1',
        display_name: 'Test User',
        email: 'user@example.com',
        selected_team_id: 'team-2',
      },
    }
    mockTeamsReturn = {
      data: [
        {
          ...defaultTeams.data[0],
          id: 'team-2',
          name: 'Personal Team',
          slug: 'personal-team',
          role: 'admin',
          is_selected: true,
          max_seats: 1,
        },
      ],
      isLoading: false,
    }
    mockMembersReturn = {
      data: [
        {
          id: 'member-2',
          team_id: 'team-2',
          user_id: 'user-2',
          user_email: 'teammate@example.com',
          user_display_name: 'Teammate',
          role: 'member',
          created_at: '2024-01-02T00:00:00Z',
        },
      ],
      isLoading: false,
    }

    renderComponent()

    expect(screen.getByTitle('Remove member')).toBeInTheDocument()
  })

  it('uses authoritative seat usage without reading invites the member cannot list', () => {
    mockTeamsReturn = {
      data: [{
        ...defaultTeams.data[0],
        role: 'member',
        occupied_seats: 4,
        capabilities: {
          can_list_invites: false,
          can_manage_members: false,
          can_manage_invites: false,
        },
      }],
      isLoading: false,
    }
    mockInvitesReturn = { data: undefined }

    renderComponent()

    expect(mockUseTeamInvites).toHaveBeenCalledWith('team-1', false)
    expect(screen.getByText(/4 \/ 5 seats used/i)).toBeInTheDocument()
    expect(screen.queryByText('Unable to load team details.')).not.toBeInTheDocument()
  })
})
