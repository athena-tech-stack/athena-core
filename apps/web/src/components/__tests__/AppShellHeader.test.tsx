import { fireEvent, render, screen, waitFor } from '@testing-library/react'
import { MemoryRouter } from 'react-router-dom'
import { beforeEach, describe, expect, it, vi } from 'vitest'

import AppShellHeader from '../AppShellHeader'

const mockLogout = vi.fn()
const mockUseLab = vi.fn()
const mockRefetchUser = vi.fn()
const mockRefetchTeams = vi.fn()

let mockCurrentUserReturn: unknown
let mockTeamsReturn: unknown
let mockLabReturn: unknown

vi.mock('@/stores/auth', () => ({
  useAuthStore: (selector: (state: { logout: typeof mockLogout }) => unknown) =>
    selector({ logout: mockLogout }),
}))

vi.mock('@/api/hooks', () => ({
  useCurrentUser: () => mockCurrentUserReturn,
  useMyTeams: () => mockTeamsReturn,
  useLab: (labId: string) => mockUseLab(labId),
}))

const testUser = {
  id: 'user-1',
  email: 'richard@example.com',
  display_name: 'Richard Rex',
  selected_team_id: 'team-1',
}

const testTeam = {
  id: 'team-1',
  name: "Richard Rex's Team",
  slug: 'richard-rex',
  role: 'admin',
  is_active: true,
  max_seats: 5,
  occupied_seats: 1,
  created_at: '2026-01-01T00:00:00Z',
}

function renderHeader(path: string) {
  return render(
    <MemoryRouter initialEntries={[path]}>
      <AppShellHeader />
    </MemoryRouter>,
  )
}

function labsSegment() {
  const labsLink = screen.getByRole('link', { name: /^Labs$/ })
  const segment = labsLink.parentElement
  if (!segment) throw new Error('Labs breadcrumb segment was not rendered')
  return segment
}

describe('AppShellHeader', () => {
  beforeEach(() => {
    vi.clearAllMocks()
    mockCurrentUserReturn = {
      data: testUser,
      isError: false,
      refetch: mockRefetchUser,
    }
    mockTeamsReturn = {
      data: [testTeam],
      isLoading: false,
      isError: false,
      refetch: mockRefetchTeams,
    }
    mockLabReturn = { data: undefined }
    mockUseLab.mockImplementation(() => mockLabReturn)
  })

  it('keeps the Labs breadcrumb collapsed while the team crumb is loading', () => {
    mockTeamsReturn = {
      data: undefined,
      isLoading: true,
      isError: false,
      refetch: mockRefetchTeams,
    }

    renderHeader('/app/labs')

    expect(labsSegment()).toHaveClass('max-w-0')
  })

  it('offers account retry instead of fabricating identity after a failed first read', () => {
    mockCurrentUserReturn = {
      data: undefined,
      isError: true,
      refetch: mockRefetchUser,
    }

    renderHeader('/app/labs')

    expect(screen.queryByText('?')).not.toBeInTheDocument()
    expect(screen.queryByText('Profile')).not.toBeInTheDocument()
    fireEvent.click(screen.getByRole('button', { name: 'Retry account' }))
    expect(mockRefetchUser).toHaveBeenCalledOnce()
  })

  it('reserves the account slot silently while identity is loading', () => {
    mockCurrentUserReturn = {
      data: undefined,
      isError: false,
      refetch: mockRefetchUser,
    }

    renderHeader('/app/labs')

    expect(screen.queryByText('Loading account…')).not.toBeInTheDocument()
    expect(screen.queryByText('?')).not.toBeInTheDocument()
    expect(screen.queryByRole('button', { name: 'Retry account' })).not.toBeInTheDocument()
  })

  it('keeps cached account identity through a refresh failure', () => {
    mockCurrentUserReturn = {
      data: testUser,
      isError: true,
      refetch: mockRefetchUser,
    }

    renderHeader('/app/labs')

    expect(screen.getByText('Richard Rex')).toBeInTheDocument()
    expect(screen.queryByRole('button', { name: 'Retry account' })).not.toBeInTheDocument()
  })

  it('offers team retry instead of silently dropping a failed first breadcrumb read', async () => {
    mockTeamsReturn = {
      data: undefined,
      isLoading: false,
      isError: true,
      refetch: mockRefetchTeams,
    }

    renderHeader('/app/labs')

    const retry = await screen.findByRole('button', { name: 'Retry team' })
    fireEvent.click(retry)
    expect(mockRefetchTeams).toHaveBeenCalledOnce()
  })

  it('keeps a cached team breadcrumb through a refresh failure', async () => {
    mockTeamsReturn = {
      data: [testTeam],
      isLoading: false,
      isError: true,
      refetch: mockRefetchTeams,
    }

    renderHeader('/app/labs')

    expect(await screen.findByRole('link', { name: "Richard Rex's Team" })).toBeInTheDocument()
    expect(screen.queryByRole('button', { name: 'Retry team' })).not.toBeInTheDocument()
  })

  it('expands the Labs breadcrumb after the team crumb is ready', async () => {
    renderHeader('/app/labs')

    await waitFor(() => expect(labsSegment()).toHaveClass('max-w-[16rem]'))
    expect(screen.getByRole('link', { name: "Richard Rex's Team" })).toBeInTheDocument()
  })

  it('keeps lab detail routes collapsed until hover expands the header', async () => {
    mockLabReturn = { data: { id: 'lab-1', name: 'fleet-owl' } }

    renderHeader('/app/labs/lab-1')

    expect(labsSegment()).toHaveClass('max-w-0')

    fireEvent.pointerEnter(screen.getByRole('navigation'))

    await waitFor(() => expect(labsSegment()).toHaveClass('max-w-[16rem]'))
  })

  it('collapses the outgoing lab crumb smoothly when navigating back to Labs', async () => {
    mockUseLab.mockImplementation((labId: string) => (
      labId === 'lab-1'
        ? { data: { id: 'lab-1', name: 'fleet-owl' } }
        : { data: undefined }
    ))

    renderHeader('/app/labs/lab-1')

    fireEvent.pointerEnter(screen.getByRole('navigation'))

    const labName = await screen.findByText('fleet-owl')
    const labSegment = labName.parentElement
    if (!labSegment) throw new Error('Lab breadcrumb segment was not rendered')
    await waitFor(() => expect(labSegment).toHaveClass('max-w-[16rem]'))

    fireEvent.click(screen.getByRole('link', { name: /^Labs$/ }))

    await waitFor(() => {
      expect(labSegment).toHaveClass('max-w-0')
      expect(labName).toBeInTheDocument()
    })
  })
})
