import { render, screen, waitFor } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'

import SessionAttachmentPickerDialog from '../SessionAttachmentPickerDialog'
import { ApiError } from '@/api/client'
import type { Workspace } from '@/types'

const mockUseAvailableBranches = vi.fn()
const mockRefetch = vi.fn()

vi.mock('@/api/hooks', () => ({
  useRepoBranches: (...args: unknown[]) => mockUseAvailableBranches(...args),
}))

const offlineWorkspace: Workspace = {
  id: 'workspace-offline',
  lab_id: 'lab-1',
  name: 'Offline repository',
  repo_url: 'https://github.com/athena/offline-repository.git',
  repo_id: 'repo-offline',
  last_seen_at: '2026-07-25T00:00:00Z',
  last_commit_sha: 'abcdef1',
  is_dirty: false,
  current_branch: 'main',
  status: 'disconnected',
  connected_daemon_count: 0,
  connected_daemons: [],
  readiness: {
    has_active_host: false,
    status_label: 'Disconnected',
  },
  created_at: '2026-07-25T00:00:00Z',
}

const connectedWorkspace: Workspace = {
  ...offlineWorkspace,
  id: 'workspace-connected',
  name: 'Connected repository',
  status: 'connected',
  connected_daemon_count: 1,
  readiness: {
    has_active_host: true,
    status_label: 'Connected',
  },
}

describe('SessionAttachmentPickerDialog', () => {
  beforeEach(() => {
    mockUseAvailableBranches.mockReturnValue({
      data: { branches: [{ name: 'main', heads: [{ source: 'published', commit_sha: 'a'.repeat(40) }] }] },
      error: null,
      isLoading: false,
      isFetching: false,
      refetch: mockRefetch,
    })
  })

  afterEach(() => {
    vi.clearAllMocks()
  })

  it('keeps the selected branch visible and attachable while offline', async () => {
    const user = userEvent.setup()
    const onAdd = vi.fn().mockResolvedValue(undefined)
    const onClose = vi.fn()

    render(
      <SessionAttachmentPickerDialog labId="lab-1"
        open
        workspaces={[offlineWorkspace]}
        labDefaultBranch="trunk"
        onClose={onClose}
        onAdd={onAdd}
      />,
    )

    await user.click(screen.getByRole('button', { name: /^repository$/i }))
    await user.click(screen.getByRole('option', { name: /offline repository/i }))

    const branchPicker = screen.getByRole('button', { name: 'Branch for Offline repository' })
    expect(branchPicker).toBeVisible()
    expect(branchPicker).toBeEnabled()
    expect(branchPicker).toHaveTextContent('main')
    const createBranch = screen.getByRole('checkbox', {
      name: /create a new branch from main/i,
    })
    expect(createBranch).not.toBeChecked()
    expect(createBranch).toBeEnabled()
    expect(screen.getByText(/checkout will remain pending until eligible compute connects/i))
      .toBeInTheDocument()

    const addButton = screen.getByRole('button', { name: /add repository/i })
    expect(addButton).toBeEnabled()
    await user.click(createBranch)
    expect(addButton).toBeEnabled()
    await user.click(createBranch)
    await user.click(addButton)

    await waitFor(() => {
      expect(onAdd).toHaveBeenCalledWith({
        workspaceId: offlineWorkspace.id,
        branchName: 'main',
        createBranch: false,
      })
    })
    expect(onClose).toHaveBeenCalledTimes(1)
  })

  it('suppresses a retained branch-query error offline and explains an existing selection', async () => {
    mockUseAvailableBranches.mockReturnValue({
      data: { branches: [{ name: 'main', heads: [{ source: 'published', commit_sha: 'a'.repeat(40) }] }] },
      error: new ApiError(503, 'Service Unavailable', {
        failure: {
          kind: 'unavailable',
          code: 'no_visible_daemon',
          message: 'No visible daemon is connected to this repository',
          retryable: true,
          certainty: 'known',
        },
      }),
      isLoading: false,
      isFetching: false,
      refetch: mockRefetch,
    })
    const user = userEvent.setup()
    const onAdd = vi.fn()

    render(
      <SessionAttachmentPickerDialog labId="lab-1"
        open
        workspaces={[offlineWorkspace]}
        labDefaultBranch="trunk"
        existingSelections={[{
          workspaceId: offlineWorkspace.id,
          branchName: 'main',
          createBranch: false,
        }]}
        onClose={vi.fn()}
        onAdd={onAdd}
      />,
    )

    await user.click(screen.getByRole('button', { name: /^repository$/i }))
    await user.click(screen.getByRole('option', { name: /offline repository/i }))

    expect(screen.getByRole('button', { name: 'Branch for Offline repository' }))
      .toHaveTextContent('main')
    expect(screen.queryByText('No visible daemon is connected to this repository'))
      .not.toBeInTheDocument()
    expect(screen.getByText(/main is already attached to this session/i)).toBeInTheDocument()
    expect(screen.getByText(/choose another branch or create a new one/i)).toBeInTheDocument()
    expect(screen.getByRole('button', { name: /add repository/i })).toBeDisabled()
    expect(onAdd).not.toHaveBeenCalled()
  })

  it('keeps a cached branch snapshot quiet when an online refresh fails', async () => {
    mockUseAvailableBranches.mockReturnValue({
      data: { branches: [{ name: 'main', heads: [{ source: 'published', commit_sha: 'a'.repeat(40) }] }] },
      error: new ApiError(503, 'Service Unavailable', {
        failure: {
          kind: 'unavailable',
          code: 'branch_refresh_unavailable',
          message: 'Failed to refresh origin branches',
          retryable: true,
          certainty: 'known',
        },
      }),
      isLoading: false,
      isFetching: true,
      refetch: mockRefetch,
    })
    const user = userEvent.setup()

    render(
      <SessionAttachmentPickerDialog labId="lab-1"
        open
        workspaces={[connectedWorkspace]}
        labDefaultBranch="trunk"
        onClose={vi.fn()}
        onAdd={vi.fn()}
      />,
    )

    await user.click(screen.getByRole('button', { name: /^repository$/i }))
    await user.click(screen.getByRole('option', { name: /connected repository/i }))

    expect(screen.getByRole('button', { name: 'Branch for Connected repository' }))
      .toHaveTextContent('main')
    expect(screen.queryByText('Unable to load branches.')).not.toBeInTheDocument()
    expect(screen.queryByRole('button', { name: 'Retry' })).not.toBeInTheDocument()
    expect(screen.getByRole('button', { name: /add repository/i })).toBeEnabled()
  })

  it('offers retry when the initial online branch read fails', async () => {
    mockUseAvailableBranches.mockReturnValue({
      data: undefined,
      error: new Error('read failed'),
      isLoading: false,
      isFetching: false,
      refetch: mockRefetch,
    })
    const user = userEvent.setup()

    render(
      <SessionAttachmentPickerDialog labId="lab-1"
        open
        workspaces={[connectedWorkspace]}
        labDefaultBranch="trunk"
        onClose={vi.fn()}
        onAdd={vi.fn()}
      />,
    )

    await user.click(screen.getByRole('button', { name: /^repository$/i }))
    await user.click(screen.getByRole('option', { name: /connected repository/i }))

    expect(screen.getByText('Unable to load branches.')).toBeInTheDocument()
    await user.click(screen.getByRole('button', { name: 'Retry' }))
    expect(mockRefetch).toHaveBeenCalledTimes(1)
  })

  it('allows the same repository on a different selected branch', async () => {
    mockUseAvailableBranches.mockReturnValue({
      data: {
        branches: [
          { name: 'main', heads: [{ source: 'published', commit_sha: 'abcdef1' }] },
          { name: 'review', heads: [{ source: 'published', commit_sha: 'abcdef2' }] },
        ],
      },
      error: null,
      isLoading: false,
      isFetching: false,
      refetch: mockRefetch,
    })
    const user = userEvent.setup()
    const onAdd = vi.fn().mockResolvedValue(undefined)

    render(
      <SessionAttachmentPickerDialog labId="lab-1"
        open
        workspaces={[connectedWorkspace]}
        labDefaultBranch="trunk"
        existingSelections={[{
          workspaceId: connectedWorkspace.id,
          branchName: 'main',
          createBranch: false,
        }]}
        onClose={vi.fn()}
        onAdd={onAdd}
      />,
    )

    await user.click(screen.getByRole('button', { name: /^repository$/i }))
    await user.click(screen.getByRole('option', { name: /connected repository/i }))
    expect(screen.getByRole('button', { name: /add repository/i })).toBeDisabled()

    await user.click(screen.getByRole('button', { name: 'Branch for Connected repository' }))
    await user.click(screen.getByRole('option', { name: /review/i }))

    expect(screen.queryByText(/already attached to this session/i)).not.toBeInTheDocument()
    const addButton = screen.getByRole('button', { name: /add repository/i })
    expect(addButton).toBeEnabled()
    await user.click(addButton)
    await waitFor(() => {
      expect(onAdd).toHaveBeenCalledWith({
        workspaceId: connectedWorkspace.id,
        branchName: 'review',
        createBranch: false,
      })
    })
  })

  it('allows an offline new generated branch to use an already attached branch as its seed', async () => {
    const user = userEvent.setup()
    const onAdd = vi.fn().mockResolvedValue(undefined)

    render(
      <SessionAttachmentPickerDialog labId="lab-1"
        open
        workspaces={[offlineWorkspace]}
        labDefaultBranch="trunk"
        existingSelections={[{
          workspaceId: offlineWorkspace.id,
          branchName: 'main',
          createBranch: false,
        }]}
        onClose={vi.fn()}
        onAdd={onAdd}
      />,
    )

    await user.click(screen.getByRole('button', { name: /^repository$/i }))
    await user.click(screen.getByRole('option', { name: /offline repository/i }))
    expect(screen.getByRole('button', { name: /add repository/i })).toBeDisabled()

    await user.click(screen.getByRole('checkbox', { name: /create a new branch from main/i }))
    expect(screen.queryByText(/already attached to this session/i)).not.toBeInTheDocument()
    const addButton = screen.getByRole('button', { name: /add repository/i })
    expect(addButton).toBeEnabled()
    await user.click(addButton)

    await waitFor(() => {
      expect(onAdd).toHaveBeenCalledWith({
        workspaceId: offlineWorkspace.id,
        branchName: 'main',
        createBranch: true,
      })
    })
  })
  it.each([{ branches: [] }, { branches: [{ name: 'review', heads: [{ source: 'published', commit_sha: 'a'.repeat(40) }] }] }])(
    'never invents a current or lab-default branch when neither is published: %j', async ({ branches }) => {
      mockUseAvailableBranches.mockReturnValue({
        data: { branches }, error: null, isLoading: false, isFetching: false, refetch: mockRefetch,
      })
      const user = userEvent.setup()
      const onAdd = vi.fn()
      render(<SessionAttachmentPickerDialog labId="lab-1" open workspaces={[offlineWorkspace]}
        labDefaultBranch="trunk" onClose={vi.fn()} onAdd={onAdd} />)
      await user.click(screen.getByRole('button', { name: /^repository$/i }))
      await user.click(screen.getByRole('option', { name: /offline repository/i }))
      const picker = screen.getByRole('button', { name: 'Branch for Offline repository' })
      expect(picker).toHaveTextContent('Select a branch')
      expect(screen.getByRole('button', { name: /add repository/i })).toBeDisabled()
      await user.click(picker)
      if (branches.length === 0) {
        expect(screen.getByText('No available branches')).toBeVisible()
      } else {
        await user.click(screen.getByRole('option', { name: /review/i }))
        expect(screen.getByRole('button', { name: /add repository/i })).toBeEnabled()
      }
      expect(screen.queryByRole('option', { name: /main|trunk/ })).not.toBeInTheDocument()
      expect(mockUseAvailableBranches).toHaveBeenCalledWith(offlineWorkspace.lab_id, offlineWorkspace.repo_id, true)
    },
  )

  it('allows a connected origin-only branch as a new branch source', async () => {
    mockUseAvailableBranches.mockReturnValue({
      data: { branches: [{ name: 'github-only', heads: [{ source: 'published', commit_sha: 'b'.repeat(40) }] }] },
      error: null, isLoading: false, isFetching: false, refetch: mockRefetch,
    })
    const user = userEvent.setup()
    const onAdd = vi.fn().mockResolvedValue(undefined)
    render(<SessionAttachmentPickerDialog labId="lab-1" open workspaces={[connectedWorkspace]}
      labDefaultBranch="main" onClose={vi.fn()} onAdd={onAdd} />)
    await user.click(screen.getByRole('button', { name: /^repository$/i }))
    await user.click(screen.getByRole('option', { name: /connected repository/i }))
    await user.click(screen.getByRole('button', { name: 'Branch for Connected repository' }))
    await user.click(screen.getByRole('option', { name: /github-only/i }))
    await user.click(screen.getByRole('checkbox', { name: /create a new branch/i }))
    await user.click(screen.getByRole('button', { name: /add repository/i }))
    expect(onAdd).toHaveBeenCalledWith({ workspaceId: connectedWorkspace.id, branchName: 'github-only', createBranch: true })
  })

  it('loads branches using the page lab when workspace rows omit lab_id', async () => {
    const workspace = { ...connectedWorkspace }
    Reflect.deleteProperty(workspace, 'lab_id')
    const user = userEvent.setup()
    render(<SessionAttachmentPickerDialog labId="lab-1" open workspaces={[workspace]}
      labDefaultBranch="main" onClose={vi.fn()} onAdd={vi.fn()} />)
    await user.click(screen.getByRole('button', { name: /^repository$/i }))
    await user.click(screen.getByRole('option', { name: /connected repository/i }))
    expect(mockUseAvailableBranches).toHaveBeenCalledWith('lab-1', workspace.repo_id, true)
    expect(screen.getByRole('button', { name: 'Branch for Connected repository' })).toHaveTextContent('main')
  })

})
