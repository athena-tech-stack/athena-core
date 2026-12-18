import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { fireEvent, render, screen, waitFor } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { QueryClient, QueryClientProvider } from '@tanstack/react-query'

import CreateSessionDialog, {
  type CreateSessionAttachmentSource,
} from '../CreateSessionDialog'
import { ApiError } from '@/api/client'
import type { SessionAttachmentSummary, Workspace } from '@/types'

const mockCreateSession = vi.fn()
const mockCreateRepoBranch = vi.fn()

vi.mock('@/api/hooks/sessions', () => ({ createRepoBranch: (...args: unknown[]) => mockCreateRepoBranch(...args) }))
const mockUseAvailableBranches = vi.fn()

vi.mock('@/api/hooks', () => ({
  useCreateSession: () => ({ mutateAsync: mockCreateSession, isPending: false }),
  useRepoBranches: (labId: string, canonicalRef: string, enabled: boolean) => {
    return mockUseAvailableBranches(labId, canonicalRef, enabled) ?? {
      data: { branches: [] },
      error: null,
      isFetching: false,
      refetch: vi.fn(),
    }
  },
}))

function workspace(id: string, branch: string | null): Workspace {
  return {
    id,
    lab_id: 'lab-1',
    name: `Repo ${id}`,
    repo_url: `https://github.com/athena/${id}`,
    repo_id: `github.com/athena/${id}`,
    last_seen_at: '2026-07-25T00:00:00Z',
    last_commit_sha: 'abcdef1',
    is_dirty: false,
    current_branch: branch,
    status: 'disconnected',
    connected_daemon_count: 0,
    connected_daemons: [],
    readiness: {
      has_active_host: false,
      status_label: 'Disconnected',
    },
    created_at: '2026-07-25T00:00:00Z',
  }
}

function connectedWorkspace(id: string, branch: string): Workspace {
  return {
    ...workspace(id, branch),
    status: 'connected',
    connected_daemon_count: 1,
    readiness: {
      has_active_host: true,
      status_label: 'Connected',
    },
  }
}

function attachment(
  id: string,
  workspaceId: string,
  branchName: string,
): SessionAttachmentSummary {
  return {
    attachment_id: id,
    position: 0,
    version: 1,
    workspace_id: workspaceId,
    branch_name: branchName,
    is_dirty: false,
    head_sha: 'abcdef1',
    published_head_sha: 'abcdef1',
    state: 'ready',
    host_compute_endpoint_id: null,
    worktree_path: null,
    workspace_sync_root: null,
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

function renderDialog({
  workspaces,
  activeSessionAttachments = [],
  attachmentSource,
  onCreated = vi.fn(),
}: {
  workspaces: Workspace[]
  activeSessionAttachments?: SessionAttachmentSummary[]
  attachmentSource?: CreateSessionAttachmentSource
  onCreated?: (sessionId: string) => void
}) {
  const queryClient = new QueryClient({
    defaultOptions: { queries: { retry: false } },
  })
  const view = render(
    <QueryClientProvider client={queryClient}>
      <CreateSessionDialog
        open
        labId="lab-1"
        labDefaultBranch="trunk"
        workspaces={workspaces}
        attachmentSource={attachmentSource ?? {
          state: 'ready',
          attachments: activeSessionAttachments,
        }}
        onClose={vi.fn()}
        onCreated={onCreated}
      />
    </QueryClientProvider>,
  )
  return { ...view, onCreated, queryClient }
}

describe('CreateSessionDialog', () => {
  beforeEach(() => {
    let nextId = 0
    vi.stubGlobal('crypto', {
      randomUUID: vi.fn(() => `uuid-${++nextId}`),
    })
    mockCreateSession.mockResolvedValue({ id: 'session-new' })
    mockCreateRepoBranch.mockImplementation(async (_lab, input) => ({ canonical_ref: input.canonical_ref, branch_name: input.name }))
    mockUseAvailableBranches.mockReturnValue(undefined)
  })

  afterEach(() => {
    vi.clearAllMocks()
    vi.unstubAllGlobals()
  })

  it('accepts the server character limit for emoji-heavy session names', async () => {
    const user = userEvent.setup()
    renderDialog({ workspaces: [] })
    const input = screen.getByLabelText('Session name (optional)')
    const title = '🧪'.repeat(255)
    expect(input).not.toHaveAttribute('maxlength')
    fireEvent.change(input, { target: { value: title + 'x' } })
    expect(input).toHaveValue(title)
    await user.click(screen.getByRole('button', { name: 'Create session' }))
    await waitFor(() => expect(mockCreateSession).toHaveBeenCalledWith(expect.objectContaining({ title })))
  })

  it('starts from exact ordered attachments with branch reuse by default', async () => {
    const user = userEvent.setup()
    const { onCreated } = renderDialog({
      workspaces: [
        workspace('workspace-1', 'main'),
        workspace('workspace-2', 'develop'),
      ],
      activeSessionAttachments: [
        attachment('attachment-1', 'workspace-2', 'review/two'),
        attachment('attachment-2', 'workspace-1', 'review/one'),
      ],
    })

    const toggles = screen.getAllByRole('checkbox', { name: /Create a new branch from/ })
    expect(toggles).toHaveLength(2)
    expect(toggles[0]).not.toBeChecked()
    expect(toggles[1]).not.toBeChecked()
    expect(mockUseAvailableBranches).toHaveBeenCalledWith('lab-1', 'github.com/athena/workspace-2', true)
    expect(mockUseAvailableBranches).toHaveBeenCalledWith('lab-1', 'github.com/athena/workspace-1', true)
    await user.click(toggles[0])
    await user.click(screen.getByRole('button', { name: 'Create session' }))

    await waitFor(() => {
      expect(mockCreateSession).toHaveBeenCalledWith({
        labId: 'lab-1',
        idempotencyKey: 'uuid-1',
        title: null,
        repos: [
          {
            canonicalRef: 'https://github.com/athena/workspace-2',
            branchName: 'session/uuid-1/0',
          },
          {
            canonicalRef: 'https://github.com/athena/workspace-1',
            branchName: 'review/one',
          },
        ],
      })
    })
    expect(mockCreateRepoBranch).toHaveBeenCalledWith('lab-1', {
      canonical_ref: 'https://github.com/athena/workspace-2',
      name: 'session/uuid-1/0',
      from_branch: 'review/two',
      idempotency_key: 'uuid-1:branch:0',
    })
    expect(onCreated).toHaveBeenCalledWith('session-new')
  })

  it('retries branch creation with the same intent before attaching', async () => {
    const user = userEvent.setup()
    mockCreateRepoBranch.mockRejectedValueOnce(new Error('Branch response lost'))
    renderDialog({
      workspaces: [workspace('workspace-1', 'main')],
      activeSessionAttachments: [attachment('attachment-1', 'workspace-1', 'main')],
    })
    await user.click(screen.getByRole('checkbox', { name: /Create a new branch from/ }))
    await user.click(screen.getByRole('button', { name: 'Create session' }))
    await screen.findByText('Branch response lost')
    expect(mockCreateSession).not.toHaveBeenCalled()
    await user.click(screen.getByRole('button', { name: 'Create session' }))
    await waitFor(() => expect(mockCreateSession).toHaveBeenCalledTimes(1))
    expect(mockCreateRepoBranch.mock.calls[1]).toEqual(mockCreateRepoBranch.mock.calls[0])
    expect(mockCreateSession.mock.calls[0][0].repos[0].branchName).toBe('session/uuid-1/0')
  })

  it('does not infer attachments from synced workspaces', async () => {
    const user = userEvent.setup()
    renderDialog({
      workspaces: [
        workspace('workspace-1', 'main'),
        workspace('workspace-2', 'develop'),
      ],
    })

    expect(
      screen.getByText('This session will start without repository attachments.'),
    ).toBeInTheDocument()
    await user.type(screen.getByRole('textbox', { name: 'Session name (optional)' }), '   ')
    await user.click(screen.getByRole('button', { name: 'Create session' }))

    await waitFor(() => {
      expect(mockCreateSession).toHaveBeenCalledWith({
        labId: 'lab-1',
        idempotencyKey: 'uuid-1',
        title: null,
        repos: [],
      })
    })
  })

  it('submits a trimmed explicit name', async () => {
    const user = userEvent.setup()
    renderDialog({ workspaces: [] })

    const nameInput = screen.getByRole('textbox', { name: 'Session name (optional)' })
    expect(nameInput).toHaveAttribute('placeholder', 'e.g. Circle packing research')

    await user.type(nameInput, '  Circle packing research  ')
    await user.click(screen.getByRole('button', { name: 'Create session' }))

    await waitFor(() => {
      expect(mockCreateSession).toHaveBeenCalledWith({
        labId: 'lab-1',
        idempotencyKey: 'uuid-1',
        title: 'Circle packing research',
        repos: [],
      })
    })
  })

  it('surfaces creation failures without leaving the dialog', async () => {
    const user = userEvent.setup()
    mockCreateSession.mockRejectedValue(new ApiError(503, 'Service Unavailable', {
      failure: {
        kind: 'unavailable',
        code: 'session_create_unavailable',
        message: 'Unable to create this session.',
        retryable: true,
        certainty: 'known',
      },
    }))
    renderDialog({ workspaces: [] })

    await user.click(screen.getByRole('button', { name: 'Create session' }))
    expect(await screen.findByText('Unable to create this session.')).toBeInTheDocument()
  })

  it('retries the exact first request across topology refreshes', async () => {
    const user = userEvent.setup()
    mockCreateSession
      .mockRejectedValueOnce(new ApiError(503, 'Service Unavailable', {
        failure: {
          kind: 'unavailable',
          code: 'session_initialization_timeout',
          message: 'Initialization timed out.',
          retryable: true,
          certainty: 'unknown',
        },
      }))
      .mockResolvedValueOnce({ id: 'session-replayed' })
    const onCreated = vi.fn()
    const firstWorkspaces = [workspace('workspace-1', 'main')]
    const { rerender, queryClient } = renderDialog({
      workspaces: firstWorkspaces,
      activeSessionAttachments: [
        attachment('attachment-1', 'workspace-1', 'main'),
      ],
      onCreated,
    })

    await user.type(
      screen.getByRole('textbox', { name: 'Session name (optional)' }),
      '  Frozen research  ',
    )
    await user.click(screen.getByRole('button', { name: 'Create session' }))
    expect(await screen.findByText('Initialization timed out.')).toBeInTheDocument()
    const firstRequest = mockCreateSession.mock.calls[0][0]
    expect(firstRequest.title).toBe('Frozen research')

    rerender(
      <QueryClientProvider client={queryClient}>
        <CreateSessionDialog
          open
          labId="lab-1"
          labDefaultBranch="trunk"
          workspaces={[
            ...firstWorkspaces,
            workspace('workspace-2', 'develop'),
          ]}
          attachmentSource={{
            state: 'ready',
            attachments: [
              attachment('attachment-1', 'workspace-1', 'refreshed'),
            ],
          }}
          onClose={vi.fn()}
          onCreated={onCreated}
        />
      </QueryClientProvider>,
    )

    await user.click(screen.getByRole('button', { name: 'Create session' }))

    await waitFor(() => expect(mockCreateSession).toHaveBeenCalledTimes(2))
    expect(mockCreateSession.mock.calls[1][0]).toEqual(firstRequest)
    expect(onCreated).toHaveBeenCalledWith('session-replayed')
  })

  it('keeps a cached branch snapshot quiet during a failed refresh', async () => {
    const user = userEvent.setup()
    mockUseAvailableBranches.mockReturnValue({
      data: { branches: [] },
      error: new Error('refresh failed'),
      isFetching: true,
      isLoading: false,
      refetch: vi.fn(),
    })
    renderDialog({
      workspaces: [connectedWorkspace('workspace-1', 'main')],
      activeSessionAttachments: [
        attachment('attachment-1', 'workspace-1', 'main'),
      ],
    })

    await user.click(screen.getByRole('button', { name: 'Branch for Repo workspace-1' }))

    expect(screen.queryByText('Unable to load branches.')).not.toBeInTheDocument()
    expect(screen.queryByText('Loading branches…')).not.toBeInTheDocument()
  })

  it('keeps an unavailable attachment source distinct from an empty attachment list', async () => {
    const user = userEvent.setup()
    const retry = vi.fn()
    renderDialog({
      workspaces: [],
      attachmentSource: { state: 'unavailable', retry },
    })

    expect(screen.getByRole('alert')).toHaveTextContent(
      'Could not load repository attachments.',
    )
    expect(screen.getByText('Repository attachments unavailable')).toBeInTheDocument()
    expect(screen.queryByText(
      'This session will start without repository attachments.',
    )).not.toBeInTheDocument()
    expect(screen.getByRole('button', { name: 'Create session' })).toBeDisabled()

    await user.click(screen.getByRole('button', { name: 'Retry' }))
    expect(retry).toHaveBeenCalledOnce()
    expect(mockCreateSession).not.toHaveBeenCalled()
  })

  it('initializes attachments when the first ready snapshot arrives after opening', async () => {
    const queryClient = new QueryClient({
      defaultOptions: { queries: { retry: false } },
    })
    const props = {
      open: true,
      labId: 'lab-1',
      labDefaultBranch: 'trunk',
      workspaces: [workspace('workspace-1', 'main')],
      onClose: vi.fn(),
      onCreated: vi.fn(),
    }
    const { rerender } = render(
      <QueryClientProvider client={queryClient}>
        <CreateSessionDialog
          {...props}
          attachmentSource={{ state: 'loading' }}
        />
      </QueryClientProvider>,
    )

    expect(screen.getByRole('status', { name: 'Loading repository attachments' })).toBeInTheDocument()
    expect(screen.getByText('Repository attachments')).toBeInTheDocument()
    expect(screen.queryByText('Loading repository attachments…')).not.toBeInTheDocument()
    expect(screen.getByRole('button', { name: 'Create session' })).toBeDisabled()

    rerender(
      <QueryClientProvider client={queryClient}>
        <CreateSessionDialog
          {...props}
          attachmentSource={{
            state: 'ready',
            attachments: [attachment('attachment-1', 'workspace-1', 'main')],
          }}
        />
      </QueryClientProvider>,
    )

    expect(await screen.findByText('1 repository attachment')).toBeInTheDocument()
    expect(screen.getByRole('checkbox', { name: 'Create a new branch from main' })).not.toBeChecked()
    expect(screen.getByRole('button', { name: 'Create session' })).toBeEnabled()
  })
})
