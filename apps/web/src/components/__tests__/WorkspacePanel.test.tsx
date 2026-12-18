import { describe, expect, it, vi } from 'vitest'
import { render, screen, waitFor, within } from '@testing-library/react'
import userEvent from '@testing-library/user-event'

import { WorkspacePanel } from '../WorkspacePanel'
import type { SessionAttachmentSummary, Workspace } from '@/types'

const mockAppendAttachments = vi.fn()
const mockDeleteAttachment = vi.fn()

vi.mock('@/api/hooks', () => ({
  useAppendSessionAttachments: () => ({
    mutateAsync: mockAppendAttachments,
    isPending: false,
  }),
  useDeleteSessionAttachment: () => ({
    mutateAsync: mockDeleteAttachment,
    isPending: false,
  }),
  useRepoBranches: () => ({
    data: {
      branches: [{ name: 'main', heads: [{ source: 'published', commit_sha: 'abcdef1' }] }],
    },
    error: null,
    isLoading: false,
    isFetching: false,
    refetch: vi.fn(),
  }),
}))

vi.mock('../BranchDropdown', () => ({
  BranchDropdown: ({
    attachment,
    readOnly,
  }: {
    attachment: SessionAttachmentSummary
    readOnly?: boolean
  }) => (
    <div
      data-testid={`branch-${attachment.attachment_id}`}
      data-read-only={readOnly ? 'true' : 'false'}
    >
      {attachment.branch_name}
    </div>
  ),
}))

function workspace(id: string, name: string): Workspace {
  return {
    id,
    lab_id: 'lab-1',
    name,
    repo_url: `https://github.com/athena/${id}`,
    last_seen_at: '2026-07-25T00:00:00Z',
    last_commit_sha: 'abcdef1',
    is_dirty: false,
    current_branch: 'main',
    status: 'connected',
    connected_daemon_count: 1,
    connected_daemons: [],
    readiness: {
      has_active_host: true,
      status_label: 'Connected',
    },
    created_at: '2026-07-25T00:00:00Z',
  }
}

function attachment(
  id: string,
  workspaceId: string,
  position: number,
  branchName: string,
): SessionAttachmentSummary {
  return {
    attachment_id: id,
    position,
    version: 1,
    workspace_id: workspaceId,
    branch_name: branchName,
    is_dirty: false,
    head_sha: 'abcdef1',
    published_head_sha: 'abcdef1',
    state: 'ready',
    host_compute_endpoint_id: 'endpoint-1',
    worktree_path: '/tmp/worktree',
    workspace_sync_root: '/tmp/repo',
    checkout_status_label: 'Ready',
    checkout_unavailable: false,
    spawn_default_seed_branch_name: branchName,
    spawn_offline_helper_text: '',
    run_allowed: true,
    run_warning: null,
    run_block_reason: null,
    publish_allowed: true,
    publish_block_reason: null,
  }
}

describe('WorkspacePanel', () => {
  it('does not project a failed workspace read as an empty collection', async () => {
    const onRetryLoad = vi.fn()
    render(
      <WorkspacePanel
        workspaces={[]}
        labId="lab-1"
        labName="Lab"
        loadError
        onRetryLoad={onRetryLoad}
      />,
    )

    expect(screen.getByRole('alert')).toHaveTextContent('Unable to load workspace state.')
    expect(screen.queryByText('No repositories are attached to this session.')).not.toBeInTheDocument()
    await userEvent.setup().click(screen.getByRole('button', { name: 'Retry' }))
    expect(onRetryLoad).toHaveBeenCalledOnce()
  })

  it('groups repositories by first appearance and preserves attachment order within each group', () => {
    const first = attachment('attachment-2', 'workspace-2', 4, 'feature/two')
    const second = attachment('attachment-1', 'workspace-1', 1, 'feature/one')
    const third = attachment('attachment-3', 'workspace-2', 8, 'review/two')
    render(
      <WorkspacePanel
        workspaces={[
          workspace('workspace-1', 'One'),
          workspace('workspace-2', 'Two'),
        ]}
        labId="lab-1"
        labName="Lab"
        sessionId="session-1"
        sessionAttachments={[first, second, third]}
      />,
    )

    expect(screen.getAllByTestId(/session-attachment-/).map((row) => row.dataset.testid))
      .toEqual([
        'session-attachment-attachment-2',
        'session-attachment-attachment-3',
        'session-attachment-attachment-1',
      ])
    expect(screen.getAllByTestId(/branch-/).map((row) => row.textContent))
      .toEqual(['feature/two', 'review/two', 'feature/one'])
    expect(screen.getAllByTestId(/workspace-attachment-group-/).map((group) => group.dataset.testid))
      .toEqual([
        'workspace-attachment-group-workspace-2',
        'workspace-attachment-group-workspace-1',
      ])
  })

  it('groups repeated repositories without collapsing their attachment checkouts', () => {
    render(
      <WorkspacePanel
        workspaces={[workspace('workspace-1', 'One')]}
        labId="lab-1"
        labName="Lab"
        sessionId="session-1"
        sessionAttachments={[
          attachment('attachment-1', 'workspace-1', 0, 'main'),
          attachment('attachment-2', 'workspace-1', 1, 'review'),
        ]}
      />,
    )

    const group = screen.getByTestId('workspace-attachment-group-workspace-1')
    expect(screen.getAllByText('One')).toHaveLength(1)
    expect(within(group).getByTestId('branch-attachment-1')).toHaveTextContent('main')
    expect(within(group).getByTestId('branch-attachment-2')).toHaveTextContent('review')
    expect(screen.getAllByText('1 connected')).toHaveLength(2)
  })

  it('shows a session-local empty state when the selected session has no attachments', () => {
    render(
      <WorkspacePanel
        workspaces={[workspace('workspace-1', 'One')]}
        labId="lab-1"
        labName="Lab"
        sessionId="session-1"
        sessionAttachments={[]}
      />,
    )

    expect(screen.getByText('No repositories are attached to this session.')).toBeInTheDocument()
    expect(screen.queryByRole('button', { name: 'New session' })).not.toBeInTheDocument()
  })

  it('offers one dotted add-repository tile for an editable empty session', async () => {
    const user = userEvent.setup()
    render(
      <WorkspacePanel
        workspaces={[workspace('workspace-1', 'One')]}
        labId="lab-1"
        labName="Lab"
        sessionId="session-1"
        sessionAttachments={[]}
        canManageSessions
      />,
    )

    expect(screen.queryByRole('button', { name: 'Add repository attachment' }))
      .not.toBeInTheDocument()
    await user.click(screen.getByRole('button', { name: 'Add repository' }))
    expect(screen.getByRole('dialog', { name: 'Add repository' })).toBeInTheDocument()
  })

  it('passes existing session selections to the attachment picker', async () => {
    const user = userEvent.setup()
    render(
      <WorkspacePanel
        workspaces={[workspace('workspace-1', 'One')]}
        labId="lab-1"
        labName="Lab"
        sessionId="session-1"
        sessionAttachments={[attachment('attachment-1', 'workspace-1', 0, 'main')]}
        canManageSessions
      />,
    )

    await user.click(screen.getByRole('button', { name: 'Add repository attachment' }))
    const dialog = screen.getByRole('dialog', { name: 'Add repository' })
    await user.click(within(dialog).getByRole('button', { name: /^repository$/i }))
    await user.click(screen.getByRole('option', { name: /One/i }))

    expect(within(dialog).getByText(/main is already attached to this session/i))
      .toBeInTheDocument()
    expect(within(dialog).getByRole('button', { name: /add repository/i })).toBeDisabled()
  })

  it('offers session creation when no session is selected', async () => {
    const user = userEvent.setup()
    const onCreateSession = vi.fn()
    render(
      <WorkspacePanel
        workspaces={[]}
        labId="lab-1"
        labName="Lab"
        sessionId={null}
        sessionAttachments={[]}
        canManageSessions
        onCreateSession={onCreateSession}
      />,
    )

    await user.click(screen.getByRole('button', { name: 'New session' }))
    expect(onCreateSession).toHaveBeenCalledTimes(1)
  })

  it('offers one session-wide retry beside the Workspaces title', async () => {
    const user = userEvent.setup()
    const onRetrySessionPreparation = vi.fn()
    render(
      <WorkspacePanel
        workspaces={[
          workspace('workspace-1', 'One'),
          workspace('workspace-2', 'Two'),
        ]}
        labId="lab-1"
        labName="Lab"
        sessionId="session-1"
        canManageSessions
        sessionAttachments={[
          {
            ...attachment('attachment-1', 'workspace-1', 0, 'main'),
            state: 'error',
            checkout_status_label: 'Init failed',
            checkout_unavailable: true,
            preparation_failure: {
              kind: 'conflict',
              code: 'existing_worktree_conflict',
              message: 'Branch feature/x is already checked out in this clone.',
              retryable: false,
              certainty: 'known',
            },
          },
          {
            ...attachment('attachment-2', 'workspace-2', 1, 'main'),
            state: 'error',
            checkout_status_label: 'Host unavailable',
            checkout_unavailable: true,
          },
        ]}
        onRetrySessionPreparation={onRetrySessionPreparation}
      />,
    )

    const workspacesHeader = screen.getByText('Workspaces').parentElement
    const retry = screen.getByRole('button', { name: 'Retry session checkouts' })
    expect(workspacesHeader).toContainElement(retry)
    expect(retry).toHaveTextContent('Retry')
    expect(retry.querySelector('svg')).toBeNull()
    expect(screen.getAllByRole('button', { name: 'Retry session checkouts' })).toHaveLength(1)
    expect(screen.getAllByText('Session checkout')[0].parentElement)
      .toContainElement(screen.getByRole('button', { name: 'Init failed' }))
    expect(screen.getAllByText('Session checkout')[1].parentElement)
      .toContainElement(screen.getByRole('button', { name: 'Host unavailable' }))
    expect(screen.queryByText('Init failed')).not.toBeInTheDocument()
    expect(screen.queryByText('Branch feature/x is already checked out in this clone.')).not.toBeInTheDocument()
    const indicator = screen.getByRole('button', { name: 'Init failed' })
    await user.hover(indicator)
    expect(screen.getByRole('tooltip')).toHaveTextContent('Branch feature/x is already checked out in this clone.')
    expect(indicator).toHaveAccessibleDescription('Init failed. Last preparation failure: Branch feature/x is already checked out in this clone.')
    await user.unhover(indicator)
    expect(screen.queryByRole('tooltip')).not.toBeInTheDocument()

    await user.click(indicator)
    expect(screen.getByRole('tooltip')).toBeVisible()
    await user.keyboard('{Escape}')
    expect(screen.queryByRole('tooltip')).not.toBeInTheDocument()
    await user.tab()
    expect(screen.getByRole('button', { name: 'Remove Two attachment' })).toHaveFocus()
    await user.tab()
    expect(screen.getByRole('tooltip')).toHaveTextContent('Host unavailable')

    await user.click(retry)
    expect(onRetrySessionPreparation).toHaveBeenCalledTimes(1)
  })

  it('leads with current checkout status while offline and retains the last failure', async () => {
    const user = userEvent.setup()
    render(
      <WorkspacePanel
        workspaces={[{
          ...workspace('workspace-1', 'One'),
          connected_daemon_count: 0,
          readiness: { has_active_host: false, status_label: 'Offline' },
        }]}
        labId="lab-1"
        labName="Lab"
        sessionId="session-1"
        sessionAttachments={[{
          ...attachment('attachment-1', 'workspace-1', 0, 'main'),
          state: 'host_unavailable',
          checkout_unavailable: true,
          checkout_status_label: 'Host unavailable',
          preparation_failure: {
            kind: 'conflict',
            code: 'conflict',
            message: 'portable placement rejected: source HEAD differs from published HEAD',
            retryable: false,
            certainty: 'known',
          },
        }]}
      />,
    )
    await user.hover(screen.getByRole('button', { name: 'Host unavailable' }))
    expect(screen.getByRole('tooltip')).toHaveTextContent(
      /^Host unavailable\. Last preparation failure: portable placement rejected: source HEAD differs from published HEAD$/,
    )
  })

  it('renders attachment state without mutation controls for viewers', () => {
    render(
      <WorkspacePanel
        workspaces={[workspace('workspace-1', 'One')]}
        labId="lab-1"
        labName="Lab"
        sessionId="session-1"
        canManageSessions={false}
        sessionAttachments={[
          {
            ...attachment('attachment-1', 'workspace-1', 0, 'main'),
            checkout_unavailable: true,
          },
        ]}
        onRetrySessionPreparation={vi.fn()}
      />,
    )

    expect(screen.getByTestId('branch-attachment-1')).toHaveAttribute(
      'data-read-only',
      'true',
    )
    expect(screen.queryByRole('button', { name: 'Add repository attachment' }))
      .not.toBeInTheDocument()
    expect(screen.queryByRole('button', { name: /Remove One attachment/ }))
      .not.toBeInTheDocument()
    expect(screen.queryByRole('button', { name: 'Retry session checkouts' }))
      .not.toBeInTheDocument()
  })

  it('previews the exact attachment in a concise remove confirmation', async () => {
    const user = userEvent.setup()
    mockDeleteAttachment.mockResolvedValueOnce(undefined)
    const selected = attachment('attachment-1', 'workspace-1', 0, 'review')
    render(
      <WorkspacePanel
        workspaces={[workspace('workspace-1', 'One')]}
        labId="lab-1"
        labName="Lab"
        sessionId="session-1"
        canManageSessions
        sessionAttachments={[selected]}
      />,
    )

    await user.click(screen.getByRole('button', { name: 'Remove One attachment' }))
    const dialog = screen.getByRole('alertdialog', { name: 'Remove attachment?' })
    expect(within(dialog).getByText('One')).toBeInTheDocument()
    expect(within(dialog).getByText('https://github.com/athena/workspace-1'))
      .toBeInTheDocument()
    expect(within(dialog).getByText('review')).toBeInTheDocument()
    expect(within(dialog).queryByRole('button', { name: /branch/i })).not.toBeInTheDocument()

    await user.click(within(dialog).getByRole('button', { name: 'Remove' }))
    await waitFor(() => {
      expect(mockDeleteAttachment).toHaveBeenCalledWith({
        labId: 'lab-1',
        sessionId: 'session-1',
        attachmentId: selected.attachment_id,
        operationId: expect.any(String),
      })
    })
  })

  it('shows daemon connectivity without exposing a hover detail list', () => {
    const connectedWorkspace = {
      ...workspace('workspace-1', 'One'),
      connected_daemons: [{
        compute_endpoint_id: 'endpoint-private',
        compute_pool_id: 'pool-private',
        connection_generation: 1,
        name: 'private-daemon-name',
        machine_id: 'private-machine',
        local_path: '/private/worktree/path',
        current_branch: 'main',
        is_selected_surface: true,
        is_preferred_host: true,
        is_active_host: true,
      }],
    }
    render(
      <WorkspacePanel
        workspaces={[connectedWorkspace]}
        labId="lab-1"
        labName="Lab"
        sessionId="session-1"
        sessionAttachments={[attachment('attachment-1', 'workspace-1', 0, 'main')]}
      />,
    )

    expect(screen.getAllByText('1 connected')).toHaveLength(2)
    expect(screen.queryByText('private-daemon-name')).not.toBeInTheDocument()
    expect(screen.queryByText('/private/worktree/path')).not.toBeInTheDocument()
  })
})
