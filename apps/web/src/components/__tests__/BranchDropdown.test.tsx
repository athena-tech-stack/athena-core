import { beforeEach, describe, expect, it, vi } from 'vitest'
import { render, screen, waitFor } from '@testing-library/react'
import userEvent from '@testing-library/user-event'

import { BranchDropdown } from '../BranchDropdown'
import type { SessionAttachmentSummary } from '@/types'

const mocks = vi.hoisted(() => ({
  availableBranches: vi.fn(),
  select: vi.fn(),
  refetch: vi.fn(),
  selectPending: false,
}))

vi.mock('@/api/hooks', () => ({
  useRepoBranches: () => mocks.availableBranches(),
  useSelectSessionAttachmentBranch: () => ({
    mutateAsync: mocks.select,
    isPending: mocks.selectPending,
  }),
}))

function attachment(overrides: Partial<SessionAttachmentSummary> = {}): SessionAttachmentSummary {
  return {
    attachment_id: 'attachment-1',
    position: 0,
    version: 7,
    workspace_id: 'workspace-1',
    branch_name: 'main',
    is_dirty: false,
    head_sha: 'aaaaaaa',
    published_head_sha: 'aaaaaaa',
    state: 'ready',
    host_compute_endpoint_id: 'endpoint-1',
    worktree_path: '/tmp/worktree',
    workspace_sync_root: '/tmp/repo',
    checkout_status_label: 'Ready',
    checkout_unavailable: false,
    spawn_default_seed_branch_name: 'main',
    spawn_offline_helper_text: '',
    run_allowed: true,
    run_warning: null,
    run_block_reason: null,
    publish_allowed: true,
    publish_block_reason: null,
    ...overrides,
  }
}

function renderDropdown(value = attachment(), readOnly = false) {
  return render(
    <BranchDropdown
      labId="lab-1"
      sessionId="session-1"
      canonicalRef="github.com/test/repo"
      workspaceName="Repo"
      attachment={value}
      readOnly={readOnly}
    />,
  )
}

describe('BranchDropdown', () => {
  beforeEach(() => {
    vi.clearAllMocks()
    mocks.select.mockResolvedValue(attachment({ branch_name: 'feature/review', version: 8 }))
    mocks.refetch.mockResolvedValue(undefined)
    mocks.selectPending = false
    mocks.availableBranches.mockReturnValue({
      data: {
        branches: [
          { name: 'main', heads: [{ source: 'published', commit_sha: 'aaaaaaa' }] },
          { name: 'feature/review', heads: [{ source: 'published', commit_sha: 'bbbbbbb' }] },
        ],
      },
      error: null,
      isFetching: false,
      isLoading: false,
      refetch: mocks.refetch,
    })
  })

  it('shows only published commits without source warnings', async () => {
    const user = userEvent.setup()
    mocks.availableBranches.mockReturnValue({
      data: {
        branches: [{ name: 'main', heads: [
          { source: 'published', commit_sha: 'aaaaaaa' },
          { source: 'origin', commit_sha: 'bbbbbbb' },
        ] }, { name: 'unpublished', heads: [{ source: 'origin', commit_sha: 'ccccccc' }] }],
        availability: [{ source: 'published', error: null }, { source: 'origin', error: null }],
      }, refetch: mocks.refetch,
    })
    const view = renderDropdown()
    await user.click(screen.getByRole('button', { name: 'Switch branch for Repo' }))
    expect(screen.getByRole('option', { name: /main/ })).toHaveTextContent('@ aaaaaaa')
    expect(screen.getByRole('option', { name: 'unpublished' })).not.toHaveTextContent('@')
    expect(screen.queryByText(/bbbbbbb|ccccccc/)).not.toBeInTheDocument()
    expect(screen.queryByText(/Published @|Origin @/)).not.toBeInTheDocument()
    mocks.availableBranches.mockReturnValue({
      data: {
        branches: [{ name: 'main', heads: [{ source: 'published', commit_sha: 'aaaaaaa' }] }],
        availability: [{ source: 'published', error: null }, { source: 'origin', error: 'Endpoint unavailable' }],
      }, refetch: mocks.refetch,
    })
    view.rerender(<BranchDropdown labId="lab-1" sessionId="session-1" canonicalRef="github.com/test/repo" workspaceName="Repo" attachment={attachment()} />)
    expect(screen.queryByText(/Origin unavailable|Endpoint unavailable/)).not.toBeInTheDocument()
    expect(screen.getByRole('option', { name: /main/ })).toBeEnabled()
    expect(screen.queryByText('Origin @ bbbbbbb')).not.toBeInTheDocument()
  })

  it('selects an origin branch with optimistic versioning', async () => {
    const user = userEvent.setup()
    renderDropdown()

    await user.click(screen.getByRole('button', { name: 'Switch branch for Repo' }))
    await user.click(screen.getByRole('option', { name: /feature\/review/i }))

    await waitFor(() => {
      expect(mocks.select).toHaveBeenCalledWith({
        labId: 'lab-1',
        sessionId: 'session-1',
        attachmentId: 'attachment-1',
        branchName: 'feature/review',
        expectedVersion: 7,
      })
    })
  })

  it('blocks a dirty attachment locally', async () => {
    const user = userEvent.setup()
    renderDropdown(attachment({
      is_dirty: true,
      state: 'dirty',
      checkout_status_label: 'Uncommitted',
    }))

    expect(screen.getAllByText('(Uncommitted)')).toHaveLength(1)

    await user.click(screen.getByRole('button', { name: 'Switch branch for Repo' }))
    await user.click(screen.getByRole('option', { name: /feature\/review/i }))

    expect(await screen.findByText('Commit or stash changes before switching branches.'))
      .toBeInTheDocument()
    expect(mocks.select).not.toHaveBeenCalled()
  })

  it('shows unpublished state without treating a clean attachment as dirty', async () => {
    const user = userEvent.setup()
    renderDropdown(attachment({
      is_dirty: false,
      head_sha: 'bbbbbbb',
      published_head_sha: 'aaaaaaa',
      state: 'unpublished',
      checkout_status_label: 'Unpublished',
    }))

    expect(screen.getByText('(Unpublished)')).toBeInTheDocument()

    await user.click(screen.getByRole('button', { name: 'Switch branch for Repo' }))
    await user.click(screen.getByRole('option', { name: /feature\/review/i }))

    await waitFor(() => {
      expect(mocks.select).toHaveBeenCalledWith({
        labId: 'lab-1',
        sessionId: 'session-1',
        attachmentId: 'attachment-1',
        branchName: 'feature/review',
        expectedVersion: 7,
      })
    })
  })

  it('treats selecting the current branch as a no-op', async () => {
    const user = userEvent.setup()
    renderDropdown()

    await user.click(screen.getByRole('button', { name: 'Switch branch for Repo' }))
    await user.click(screen.getByRole('option', { name: /main/i }))

    expect(mocks.select).not.toHaveBeenCalled()
  })

  it('renders branch state without an interactive branch action for viewers', () => {
    renderDropdown(attachment({
      state: 'unpublished',
      checkout_status_label: 'Unpublished',
    }), true)

    expect(screen.getByLabelText('Branch for Repo')).toHaveTextContent('main')
    expect(screen.getByText('(Unpublished)')).toBeInTheDocument()
    expect(screen.queryByRole('button', { name: 'Switch branch for Repo' }))
      .not.toBeInTheDocument()
    expect(mocks.refetch).not.toHaveBeenCalled()
  })

  it('does not render a status label for a ready attachment', () => {
    renderDropdown()

    expect(screen.queryByText('(Ready)')).not.toBeInTheDocument()
    expect(screen.queryByText('(Uncommitted)')).not.toBeInTheDocument()
    expect(screen.queryByText('(Unpublished)')).not.toBeInTheDocument()
  })

  it('keeps a cached branch snapshot quiet while a refresh fails', async () => {
    const user = userEvent.setup()
    mocks.availableBranches.mockReturnValue({
      data: { branches: [] },
      error: new Error('refresh failed'),
      isFetching: true,
      isLoading: false,
      refetch: mocks.refetch,
    })

    renderDropdown()
    await user.click(screen.getByRole('button', { name: 'Switch branch for Repo' }))

    expect(screen.queryByText('Unable to load branches.')).not.toBeInTheDocument()
    expect(screen.queryByRole('button', { name: 'Retry' })).not.toBeInTheDocument()
  })

  it('offers retry when the initial branch read fails', async () => {
    const user = userEvent.setup()
    mocks.availableBranches.mockReturnValue({
      data: undefined,
      error: new Error('read failed'),
      isFetching: false,
      isLoading: false,
      refetch: mocks.refetch,
    })

    renderDropdown()
    await user.click(screen.getByRole('button', { name: 'Switch branch for Repo' }))

    expect(screen.getByText('Unable to load branches.')).toBeInTheDocument()
    await user.click(screen.getByRole('button', { name: 'Retry' }))
    expect(mocks.refetch).toHaveBeenCalled()
  })
})
