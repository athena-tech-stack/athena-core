import { LabTabPanel } from '@/pages/lab/LabTabPanel'
import { render, screen } from '@testing-library/react'
import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import type { ConfigRef, DiscoverySource } from '@athena/contracts/generated/shared-contracts'
import type { ReactElement } from 'react'
import userEvent from '@testing-library/user-event'
import { beforeEach, describe, expect, it, vi } from 'vitest'

import ConfigPanel from '../panels/ConfigPanel'
import type { RunExecutionPlanNode } from '@/types'

const mockUseDiscoveryOptional = vi.fn()
const { mockUseRunAttemptIo, mockUseRunNodeSessions } = vi.hoisted(() => ({
  mockUseRunAttemptIo: vi.fn(),
  mockUseRunNodeSessions: vi.fn(),
}))
const BLOCK_CONFIG_REF: ConfigRef = {
  search_path: 'configs/blocks',
  config_name: 'train',
  overrides: [],
}
const READY_ATTACHMENT_SOURCE = {
  source_id: 'attachment:33333333-3333-3333-3333-333333333333',
  source_kind: 'attachment',
  workspace_id: '11111111-1111-1111-1111-111111111111',
  workspace_name: 'Workspace',
  repo_url: null,
  attachment_id: '33333333-3333-3333-3333-333333333333',
  branch_name: 'main',
  commit_sha: 'a'.repeat(40),
  is_dirty: false,
  availability: 'ready',
  availability_label: 'ready',
  availability_tone: 'active',
  is_active: true,
  can_edit_config: true,
  sdk_versions: { python: '0.1.0' },
} satisfies DiscoverySource
const RUN_NODE_SESSION = {
  id: 'session-1',
  title: 'Candidate session',
  created_at: '2026-08-01T00:00:00Z',
  last_activity: '2026-08-01T00:01:00Z',
  agent_count: 0,
  agents: [],
}

function runExecutionPlanNode(config: Record<string, unknown>): Extract<RunExecutionPlanNode, { role: 'leaf' }> {
  return { block_key: "train.py:train",
    role: 'leaf',
    config_ref: null,
    label: 'Train',
    entrypoint: 'train',
    file_path: 'train.py',
    code_ref: {
      repo_url: 'https://github.com/test/athena',
      commit_sha: 'a'.repeat(40),
    },
    environment: null,
    config,
    secrets: [],
    policy: {},
  }
}

vi.mock('@/context/DiscoveryContext', () => ({
  useDiscoveryOptional: () => mockUseDiscoveryOptional(),
}))

vi.mock('@/api/hooks', () => ({
  useRunAttemptIo: mockUseRunAttemptIo,
  useRunNodeSessions: mockUseRunNodeSessions,
}))

function renderWithQueryClient(ui: ReactElement) {
  const queryClient = new QueryClient({
    defaultOptions: {
      queries: { retry: false },
    },
  })

  return render(
    <QueryClientProvider client={queryClient}>
      {ui}
    </QueryClientProvider>,
  )
}

async function openConfigTab(user: ReturnType<typeof userEvent.setup>) {
  await user.click(screen.getByRole('button', { name: 'Config' }))
}

function renderRunNodePanel(onOpenSessionSurface = vi.fn(), onOpenAgentSurface = vi.fn()) {
  return renderWithQueryClient(
    <ConfigPanel
      node={{ block_key: "train.py:train",
        id: 'node-1',
        entrypoint: 'train',
        label: 'Train',
        file_path: 'train.py',
      }}
      onClose={vi.fn()}
      dagEdges={[]}
      runId="run-1"
      onOpenSessionSurface={onOpenSessionSurface}
      onOpenAgentSurface={onOpenAgentSurface}
    />,
  )
}

describe('ConfigPanel', () => {
  beforeEach(() => {
    vi.clearAllMocks()
    mockUseDiscoveryOptional.mockReturnValue({
      target: null,
      sources: [READY_ATTACHMENT_SOURCE],
      resolveBlockForNode: () => ({
        inputs: [],
        outputs: [],
        config: BLOCK_CONFIG_REF,
        workspace_id: '11111111-1111-1111-1111-111111111111',
        source_kind: 'attachment',
        source_id: 'attachment:33333333-3333-3333-3333-333333333333',
        attachment_id: '33333333-3333-3333-3333-333333333333',
        repo_url: null,
      }),
      resolveBlockConfigEntry: () => ({
        block_key: 'blocks/train.py:train',
        config: { foo: 'bar' },
        config_ref: BLOCK_CONFIG_REF,
        is_composed: false,
        workspace_id: '11111111-1111-1111-1111-111111111111',
        source_kind: 'attachment',
        source_id: 'attachment:33333333-3333-3333-3333-333333333333',
        attachment_id: '33333333-3333-3333-3333-333333333333',
      }),
    })
    mockUseRunNodeSessions.mockReturnValue({
      data: { sessions: [] },
      isLoading: false,
      isError: false,
      refetch: vi.fn(),
    })
    mockUseRunAttemptIo.mockReturnValue({
      data: undefined,
      isLoading: false,
      isError: false,
    })
  })

  it('hides its body portal and releases Escape while its tab is inactive', async () => {
    const close = vi.fn()
    const client = new QueryClient({ defaultOptions: { queries: { retry: false } } })
    const panel = (active: boolean) => (
      <QueryClientProvider client={client}>
        <LabTabPanel active={active} identity="lab/session">
          <ConfigPanel node={{ block_key: "train.py:train", id: 'node-1', entrypoint: 'train', label: 'Train', file_path: 'train.py' }}
            onClose={close} dagEdges={[]} runId="run-1" />
        </LabTabPanel>
      </QueryClientProvider>
    )
    const { rerender } = render(panel(true))
    const surface = document.querySelector('[data-config-panel-open]')!
    expect(surface).toBeVisible()
    rerender(panel(false))
    expect(surface).not.toBeVisible()
    await userEvent.setup().keyboard('{Escape}')
    expect(close).not.toHaveBeenCalled()
    rerender(panel(true))
    expect(document.querySelector('[data-config-panel-open]')).toBe(surface)
    expect(surface).toBeVisible()
    await userEvent.setup().keyboard('{Escape}')
    expect(close).toHaveBeenCalledOnce()
  })

  it('suspends node queries while retained and resumes the selected I/O tab', async () => {
    const user = userEvent.setup()
    const client = new QueryClient({ defaultOptions: { queries: { retry: false } } })
    const panel = (active: boolean) => (
      <QueryClientProvider client={client}>
        <LabTabPanel active={active} identity="lab/session">
          <ConfigPanel node={{ block_key: "train.py:train", id: 'node-1', entrypoint: 'train', label: 'Train', file_path: 'train.py' }}
            onClose={vi.fn()} dagEdges={[]} runId="run-1"
            runAttemptId="attempt-1" onOpenSessionSurface={vi.fn()} onOpenAgentSurface={vi.fn()} />
        </LabTabPanel>
      </QueryClientProvider>
    )
    const { rerender } = render(panel(true))
    await user.click(screen.getByRole('button', { name: 'I/O' }))
    const expectQueriesEnabled = (enabled: boolean) => {
      expect(mockUseRunNodeSessions).toHaveBeenLastCalledWith('run-1', 'node-1', {
        enabled, refetchInterval: 3000,
      })
      expect(mockUseRunAttemptIo).toHaveBeenLastCalledWith('run-1', 'attempt-1', {
        enabled, refetchInterval: 2000,
      })
    }
    expectQueriesEnabled(true)
    rerender(panel(false))
    expectQueriesEnabled(false)
    rerender(panel(true))
    // I/O stays selected, so its query resumes without another click.
    expectQueriesEnabled(true)
  })

  it('lists node-created sessions and opens an exact agent surface', async () => {
    const user = userEvent.setup()
    const onOpenSessionSurface = vi.fn()
    const onOpenAgentSurface = vi.fn()
    const onClose = vi.fn()
    mockUseRunNodeSessions.mockReturnValue({
      data: {
        sessions: [{
          id: 'session-1',
          title: 'Research candidate',
          created_at: '2026-08-01T00:00:00Z',
          last_activity: '2026-08-01T00:01:00Z',
          agent_count: 1,
          agents: [{
            id: 'agent-1',
            ordinal: 1,
            display_name: 'Agent 1',
            starter_preview: 'Evaluate the candidate',
            is_open: false,
            created_at: '2026-08-01T00:00:00Z',
          }],
        }],
      },
      isLoading: false,
      isError: false,
      refetch: vi.fn(),
    })
    renderWithQueryClient(
      <ConfigPanel
        node={{ block_key: "train.py:train",
          id: 'node-1',
          entrypoint: 'train',
          label: 'Train',
          file_path: 'train.py',
        }}
        onClose={onClose}
        dagEdges={[]}
        runId="run-1"
        onOpenSessionSurface={onOpenSessionSurface}
        onOpenAgentSurface={onOpenAgentSurface}
      />,
    )

    const sessionsTab = screen.getByRole('button', { name: 'Sessions, 1 session' })
    expect(sessionsTab).toHaveTextContent('1')
    await user.click(sessionsTab)
    const sessionsHeading = screen.getByRole('heading', { name: 'Sessions' })
    expect(sessionsHeading.parentElement).toHaveTextContent('1')
    const sessionTitle = screen.getByText('Research candidate')
    expect(sessionTitle).toHaveClass('text-fg-muted')
    expect(screen.getByText('1 agent')).toHaveClass('bg-bg-tertiary/30', 'font-mono')

    const disclosure = screen.getByRole('button', { name: 'Expand Research candidate' })
    const sessionAction = screen.getByRole('button', { name: 'Open session Research candidate' })
    expect(sessionAction).toHaveTextContent('Session')
    expect(sessionAction.querySelector('.lucide-external-link')).toBeInTheDocument()
    expect(sessionAction.querySelector('.lucide-maximize-2')).not.toBeInTheDocument()
    expect(disclosure).toHaveAttribute('aria-expanded', 'false')
    await user.click(disclosure)

    expect(onOpenSessionSurface).not.toHaveBeenCalled()
    expect(onOpenAgentSurface).not.toHaveBeenCalled()
    expect(onClose).not.toHaveBeenCalled()
    expect(screen.getByRole('button', { name: 'Collapse Research candidate' })).toHaveAttribute(
      'aria-expanded',
      'true',
    )
    expect(sessionTitle).toHaveClass('text-athena-400')
    await user.click(screen.getByRole('button', { name: '1. Evaluate the candidate' }))

    expect(onOpenAgentSurface).toHaveBeenCalledWith({
      sessionId: 'session-1',
      agentId: 'agent-1',
      controller: { runId: 'run-1', nodeId: 'node-1' },
    })
    expect(onOpenSessionSurface).not.toHaveBeenCalled()
    expect(onClose).not.toHaveBeenCalled()

    await user.click(sessionAction)
    expect(onOpenSessionSurface).toHaveBeenCalledWith({ sessionId: 'session-1' })
    expect(onOpenAgentSurface).toHaveBeenCalledOnce()
  })

  it('opens the run origin from the Sessions heading', async () => {
    const user = userEvent.setup()
    const onOpenSessionSurface = vi.fn()
    const onOpenAgentSurface = vi.fn()
    mockUseRunNodeSessions.mockReturnValue({
      data: { sessions: [RUN_NODE_SESSION] },
      isLoading: false,
      isError: false,
      refetch: vi.fn(),
    })
    renderWithQueryClient(
      <ConfigPanel
        node={{ block_key: "train.py:train",
          id: 'node-1',
          entrypoint: 'train',
          label: 'Train',
          file_path: 'train.py',
        }}
        onClose={vi.fn()}
        dagEdges={[]}
        runId="run-1"
        runSessionTargetId="origin-session"
        onOpenSessionSurface={onOpenSessionSurface}
        onOpenAgentSurface={onOpenAgentSurface}
      />,
    )

    await user.click(screen.getByRole('button', { name: /^Sessions/ }))
    const action = screen.getByRole('button', { name: 'Open run session' })
    expect(action).toHaveTextContent('Run session')
    expect(action.querySelector('.lucide-external-link')).toBeInTheDocument()

    await user.click(action)

    expect(onOpenSessionSurface).toHaveBeenCalledWith({
      sessionId: 'origin-session',
    })
    expect(onOpenAgentSurface).not.toHaveBeenCalled()
  })

  it('uses a separate drill action for a session with no agents', async () => {
    const user = userEvent.setup()
    const onOpenSessionSurface = vi.fn()
    const onOpenAgentSurface = vi.fn()
    const onClose = vi.fn()
    mockUseRunNodeSessions.mockReturnValue({
      data: {
        sessions: [{
          id: 'empty-session',
          title: 'Empty candidate',
          created_at: '2026-08-01T00:00:00Z',
          last_activity: '2026-08-01T00:01:00Z',
          agent_count: 0,
          agents: [],
        }],
      },
      isLoading: false,
      isError: false,
      refetch: vi.fn(),
    })
    renderWithQueryClient(
      <ConfigPanel
        node={{ block_key: "train.py:train",
          id: 'node-1',
          entrypoint: 'train',
          label: 'Train',
          file_path: 'train.py',
        }}
        onClose={onClose}
        dagEdges={[]}
        runId="run-1"
        onOpenSessionSurface={onOpenSessionSurface}
        onOpenAgentSurface={onOpenAgentSurface}
      />,
    )

    await user.click(screen.getByRole('button', { name: /^Sessions/ }))
    const sessionTitle = screen.getByText('Empty candidate')
    const sessionButton = screen.getByRole('button', { name: 'Open session Empty candidate' })
    expect(sessionTitle.closest('button')).toBeNull()
    expect(screen.queryByRole('button', { name: 'Expand Empty candidate' })).not.toBeInTheDocument()

    await user.click(sessionButton)

    expect(onOpenSessionSurface).toHaveBeenCalledWith({
      sessionId: 'empty-session',
    })
    expect(onOpenAgentSurface).not.toHaveBeenCalled()
    expect(onClose).not.toHaveBeenCalled()
  })

  it('leaves the Agent drawer accessible when the Run panel expands', async () => {
    const user = userEvent.setup()
    renderWithQueryClient(
      <ConfigPanel
        node={{ block_key: 'train.py:train', id: 'node-1', entrypoint: 'train', label: 'Train', file_path: 'train.py' }}
        onClose={vi.fn()}
        dagEdges={[]}
        runId="run-1"
        rightOffset={360}
      />,
    )
    const panel = document.querySelector<HTMLElement>('[data-config-panel-open="true"]')!
    const backdrop = panel.previousElementSibling
    expect(backdrop).toHaveClass('top-12')
    expect(backdrop).toHaveStyle({ right: '360px' })
    expect(panel.style.maxWidth).toContain('360px')
    await user.click(screen.getByRole('button', { name: 'Expand panel to canvas' }))
    expect(panel.style.width).toContain('360px')
  })

  it('keeps a fixed panel frame while switching tabs', async () => {
    const user = userEvent.setup()
    mockUseRunNodeSessions.mockReturnValue({
      data: { sessions: [RUN_NODE_SESSION] },
      isLoading: false,
      isError: false,
      refetch: vi.fn(),
    })
    renderRunNodePanel()

    const panel = document.querySelector<HTMLElement>('[data-config-panel-open="true"]')
    expect(panel).not.toBeNull()
    expect(panel).toHaveClass('h-[400px]', 'max-h-[calc(100vh-2.5rem)]')
    expect(screen.getByRole('button', { name: 'Runtime' })).toBeInTheDocument()
    expect(screen.getByRole('button', { name: 'I/O' })).toBeInTheDocument()
    expect(screen.getByTestId('config-panel-tab-body')).toHaveClass('min-h-0', 'flex-1', 'overflow-auto')

    await user.click(screen.getByRole('button', { name: 'Config' }))
    expect(document.querySelector('[data-config-panel-open="true"]')).toBe(panel)
    expect(panel).toHaveClass('h-[400px]')

    await user.click(screen.getByRole('button', { name: /^Sessions/ }))
    expect(document.querySelector('[data-config-panel-open="true"]')).toBe(panel)
    expect(panel).toHaveClass('h-[400px]')
  })

  it('opens with the block runtime declaration', async () => {
    const user = userEvent.setup()
    mockUseDiscoveryOptional.mockReturnValue({
      target: null,
      sources: [READY_ATTACHMENT_SOURCE],
      resolveBlockForNode: () => ({ block_key: "train.py:train",
        name: 'train',
        file_path: 'train.py',
        entrypoint: 'train',
        inputs: [],
        outputs: ['model'],
        config: BLOCK_CONFIG_REF,
        secrets: ['MODEL_TOKEN'],
        environment: {
          executable: ['uv', 'run', 'python', 'worker entry.py'],
          backends: ['docker', 'kubernetes'],
          image: 'ghcr.io/athena/train:latest',
          resources: {
            cpu: '2',
            memory: '4Gi',
            shared_memory: '8Gi',
            ephemeral_storage: '16Gi',
            gpu: 1,
            gpu_memory: '24Gi',
            accelerator_class: 'nvidia-l4',
          },
          env: { TOKENIZERS_PARALLELISM: 'false' },
        },
        source_id: READY_ATTACHMENT_SOURCE.source_id,
      }),
      resolveBlockConfigEntry: () => null,
    })

    renderWithQueryClient(
      <ConfigPanel
        node={{ block_key: "train.py:train",
          id: 'node-1',
          entrypoint: 'train',
          label: 'Train',
          file_path: 'train.py',
        }}
        onClose={vi.fn()}
        dagEdges={[]}
      />,
    )

    expect(screen.getByRole('heading', { name: 'Execution' })).toBeInTheDocument()
    expect(screen.getByText('uv run python "worker entry.py"')).toBeInTheDocument()
    expect(screen.getByText('Docker')).toBeInTheDocument()
    expect(screen.getByText('Kubernetes')).toBeInTheDocument()
    expect(screen.getByText('ghcr.io/athena/train:latest')).toBeInTheDocument()
    expect(screen.getByText('CPU').parentElement).toHaveTextContent('2')
    expect(screen.getByText('GPU memory').parentElement).toHaveTextContent('24Gi')
    expect(screen.getByText('TOKENIZERS_PARALLELISM').parentElement).toHaveTextContent('false')
    expect(screen.getByText('MODEL_TOKEN')).toBeInTheDocument()
    expect(screen.queryByText('No inputs')).not.toBeInTheDocument()

    await user.click(screen.getByRole('button', { name: 'I/O' }))
    expect(screen.getByText('No inputs')).toBeInTheDocument()
  })

  it('shows the authored branch and exact commit with their inline review actions', () => {
    const executionPlanNode = runExecutionPlanNode({})
    executionPlanNode.code_ref.commit_sha = 'b'.repeat(40)
    executionPlanNode.authored_code_selector = {
      repo_url: 'https://github.com/test/athena',
      branch_name: 'candidate/one',
    }

    renderWithQueryClient(
      <ConfigPanel
        node={{ block_key: "train.py:train",
          id: 'runtime-child-1',
          entrypoint: 'train',
          label: 'Runtime child',
          file_path: 'train.py',
        }}
        executionPlanNode={executionPlanNode}
        runRootCodeRef={{
          repo_url: 'https://github.com/test/athena',
          commit_sha: 'a'.repeat(40),
        }}
        runSourceBranch="main"
        onClose={vi.fn()}
        dagEdges={[]}
      />,
    )

    expect(screen.getByRole('heading', { name: 'Source' })).toBeInTheDocument()
    expect(screen.getByText('athena')).toBeInTheDocument()
    const branch = screen.getByText('candidate/one')
    expect(screen.getByText('bbbbbbbbbbbb')).toBeInTheDocument()
    expect(screen.getByRole('link', {
      name: 'Create pull request from candidate/one into main',
    })).toHaveAttribute(
      'href',
      'https://github.com/test/athena/compare/main...candidate%2Fone?expand=1',
    )
    expect(screen.getByRole('link', {
      name: 'Compare commit bbbbbbbbbbbb against root commit aaaaaaaaaaaa',
    })).toHaveAttribute(
      'href',
      `https://github.com/test/athena/compare/${'a'.repeat(40)}...${'b'.repeat(40)}`,
    )
    expect(branch.closest('dd')).toContainElement(screen.getByText('Create PR'))
    expect(screen.getByText('bbbbbbbbbbbb').closest('dd')).toContainElement(screen.getByText('Compare'))
  })

  it('compares exact commits when the Run was launched from a commit', () => {
    const executionPlanNode = runExecutionPlanNode({})
    executionPlanNode.code_ref.commit_sha = 'b'.repeat(40)
    executionPlanNode.authored_code_selector = {
      repo_url: 'https://github.com/test/athena',
      branch_name: 'candidate/one',
    }

    renderWithQueryClient(
      <ConfigPanel
        node={{ block_key: "train.py:train",
          id: 'runtime-child-1',
          entrypoint: 'train',
          label: 'Runtime child',
          file_path: 'train.py',
        }}
        executionPlanNode={executionPlanNode}
        runRootCodeRef={{
          repo_url: 'https://github.com/test/athena',
          commit_sha: 'a'.repeat(40),
        }}
        onClose={vi.fn()}
        dagEdges={[]}
      />,
    )

    expect(screen.getByRole('link', {
      name: 'Compare commit bbbbbbbbbbbb against root commit aaaaaaaaaaaa',
    })).toHaveAttribute(
      'href',
      `https://github.com/test/athena/compare/${'a'.repeat(40)}...${'b'.repeat(40)}`,
    )
    expect(screen.queryByRole('link', { name: /Create pull request/i })).not.toBeInTheDocument()
  })

  it('adds a Body tab for nodes with a runtime expansion surface', () => {
    renderWithQueryClient(
      <ConfigPanel
        node={{ block_key: "train.py:train",
          id: 'node-1',
          entrypoint: 'train',
          label: 'Train',
          file_path: 'train.py',
          role: 'leaf',
        }}
        onClose={vi.fn()}
        dagEdges={[]}
        runtimeChildCount={3}
      />,
    )

    expect(screen.getByRole('button', {
      name: 'Body, 3 materialized child nodes',
    })).toBeInTheDocument()
    expect(screen.getByRole('button', { name: 'Config' })).toBeInTheDocument()
  })

  it('omits Config for a current Run expander', () => {
    const expanderPlan: RunExecutionPlanNode = {
      ...runExecutionPlanNode({}),
      role: 'expander',
      config_ref: undefined,
      kind: 'map',
    }
    renderWithQueryClient(
      <ConfigPanel
        node={{
          id: 'map-candidates',
          label: 'Map candidates',
          role: 'expander',
          kind: 'map',
          visual_kind: 'map',
        }}
        executionPlanNode={expanderPlan}
        runtimeChildCount={0}
        onClose={vi.fn()}
        dagEdges={[]}
      />,
    )

    expect(screen.queryByRole('button', { name: 'Config' })).not.toBeInTheDocument()
    expect(screen.getByRole('button', {
      name: 'Body, 0 materialized child nodes',
    })).toBeInTheDocument()
  })

  it('hides the Sessions tab while discovering the first snapshot', () => {
    mockUseRunNodeSessions.mockReturnValue({
      data: undefined,
      isLoading: true,
      isError: false,
      refetch: vi.fn(),
    })
    renderRunNodePanel()

    expect(screen.queryByRole('button', { name: /^Sessions/ })).not.toBeInTheDocument()
    expect(mockUseRunNodeSessions).toHaveBeenLastCalledWith('run-1', 'node-1', {
      enabled: true,
      refetchInterval: 3000,
    })
  })

  it('hides the Sessions tab for a loaded empty snapshot while retaining discovery', () => {
    renderRunNodePanel()

    expect(screen.queryByRole('button', { name: /^Sessions/ })).not.toBeInTheDocument()
    expect(mockUseRunNodeSessions).toHaveBeenLastCalledWith('run-1', 'node-1', {
      enabled: true,
      refetchInterval: 3000,
    })
  })

  it('keeps the Sessions tab hidden when discovery fails without a snapshot', () => {
    mockUseRunNodeSessions.mockReturnValue({
      data: undefined,
      isLoading: false,
      isError: true,
      refetch: vi.fn(),
    })
    renderRunNodePanel()

    expect(screen.queryByRole('button', { name: /^Sessions/ })).not.toBeInTheDocument()
    expect(screen.queryByRole('alert')).not.toBeInTheDocument()
    expect(screen.queryByRole('button', { name: 'Try again' })).not.toBeInTheDocument()
  })

  it('keeps cached node sessions visible when a background refresh fails', async () => {
    const user = userEvent.setup()
    mockUseRunNodeSessions.mockReturnValue({
      data: {
        sessions: [{
          id: 'cached-session',
          title: 'Cached candidate',
          created_at: '2026-08-01T00:00:00Z',
          last_activity: '2026-08-01T00:01:00Z',
          agent_count: 0,
          agents: [],
        }],
      },
      isLoading: false,
      isError: true,
      refetch: vi.fn(),
    })
    renderRunNodePanel()

    await user.click(screen.getByRole('button', { name: /^Sessions/ }))

    expect(screen.queryByRole('alert')).not.toBeInTheDocument()
    expect(screen.getByRole('button', { name: 'Open session Cached candidate' })).toBeInTheDocument()
    expect(screen.getByText('0 agents')).toBeInTheDocument()
  })

  it('keeps the Sessions tab hidden for an empty cached snapshot', () => {
    mockUseRunNodeSessions.mockReturnValue({
      data: { sessions: [] },
      isLoading: false,
      isError: true,
      refetch: vi.fn(),
    })
    renderRunNodePanel()

    expect(screen.queryByRole('button', { name: /^Sessions/ })).not.toBeInTheDocument()
  })

  it('closes on Escape before underlying keyboard handlers consume it', async () => {
    const user = userEvent.setup()
    const onClose = vi.fn()
    const inputKeyDown = vi.fn()
    const downstreamKeyDown = vi.fn()
    window.addEventListener('keydown', downstreamKeyDown)

    try {
      renderWithQueryClient(
        <>
          <input aria-label="Session input" onKeyDown={inputKeyDown} />
          <ConfigPanel
            node={{ block_key: "train.py:train",
              id: 'node-1',
              entrypoint: 'train',
              label: 'Train',
              file_path: 'train.py',
            }}
            onClose={onClose}
            dagEdges={[]}
          />
        </>,
      )

      screen.getByLabelText('Session input').focus()
      await user.keyboard('{Escape}')

      expect(onClose).toHaveBeenCalledTimes(1)
      expect(inputKeyDown).not.toHaveBeenCalled()
      expect(downstreamKeyDown).not.toHaveBeenCalled()
    } finally {
      window.removeEventListener('keydown', downstreamKeyDown)
    }
  })

  it.each([false, true])('displays config from its selected source and preserves explicit selection (%s)', async (explicit) => {
    const user = userEvent.setup()
    const sourceId = 'attachment:44444444-4444-4444-4444-444444444444'
    const attachmentId = '44444444-4444-4444-4444-444444444444'
    const selector = explicit
      ? { repo_url: 'https://github.com/test/shared.git', branch_name: 'feature/exact' }
      : null
    const resolveBlockForNode = vi.fn((
      _node: unknown,
      preferredSourceId?: string | null,
    ) => (
      preferredSourceId === sourceId
        ? {
            inputs: [],
            outputs: [],
            config: BLOCK_CONFIG_REF,
            workspace_id: '11111111-1111-1111-1111-111111111111',
            source_kind: 'attachment',
            source_id: sourceId,
            attachment_id: attachmentId,
            repo_url: 'https://github.com/test/shared.git',
          }
        : null
    ))
    mockUseDiscoveryOptional.mockReturnValue({
      target: {
        kind: 'attachment_collection',
        labId: 'lab-1',
        attachmentIds: [
          '33333333-3333-3333-3333-333333333333',
          attachmentId,
        ],
      },
      sources: [
        {
          ...READY_ATTACHMENT_SOURCE,
          repo_url: 'https://github.com/test/shared.git',
        },
        {
          ...READY_ATTACHMENT_SOURCE,
          source_id: sourceId,
          attachment_id: attachmentId,
          repo_url: 'https://github.com/test/shared.git',
          branch_name: 'feature/exact',
        },
      ],
      resolveBlockForNode,
      resolveBlockConfigEntry: (
        _blockKey: string,
        requestedSourceId: string | null | undefined,
      ) => (
        requestedSourceId === sourceId
          ? {
              block_key: 'blocks/train.py:train',
              config: { foo: 'bar' },
              config_ref: BLOCK_CONFIG_REF,
              is_composed: false,
              workspace_id: '11111111-1111-1111-1111-111111111111',
              source_kind: 'attachment',
              source_id: sourceId,
              attachment_id: attachmentId,
            }
          : null
      ),
    })

    renderWithQueryClient(
      <ConfigPanel
        node={{ block_key: "blocks/train.py:train",
          id: 'node-1',
          entrypoint: 'train',
          label: 'Train',
          file_path: 'blocks/train.py',
          code_ref: { repo_url: 'https://github.com/test/shared.git' },
          authored_code_selector: selector,
        }}
        sourceId={sourceId}
        onClose={() => {}}
        dagEdges={[]}
      />,
    )

    await openConfigTab(user)
    expect(screen.getByText('bar')).toBeInTheDocument()

    expect(resolveBlockForNode).toHaveBeenCalledWith(expect.objectContaining({
      authored_code_selector: selector,
    }), sourceId)
  })

  it.each([false, true])('shows resolved config read-only from discovery data (composed: %s)', async (isComposed) => {
    const user = userEvent.setup()

    mockUseDiscoveryOptional.mockReturnValue({
      target: null,
      sources: [READY_ATTACHMENT_SOURCE],
      resolveBlockForNode: () => ({
        inputs: [],
        outputs: [],
        config: BLOCK_CONFIG_REF,
        workspace_id: '11111111-1111-1111-1111-111111111111',
        source_kind: 'attachment',
        source_id: 'attachment:33333333-3333-3333-3333-333333333333',
        attachment_id: '33333333-3333-3333-3333-333333333333',
        repo_url: null,
      }),
      resolveBlockConfigEntry: () => ({
        block_key: 'blocks/train.py:train',
        config: { foo: 'bar', model: { layers: 4, enabled: true, sizes: [32, 64] } },
        config_ref: BLOCK_CONFIG_REF,
        is_composed: isComposed,
        workspace_id: '11111111-1111-1111-1111-111111111111',
        source_kind: 'attachment',
        source_id: 'attachment:33333333-3333-3333-3333-333333333333',
        attachment_id: '33333333-3333-3333-3333-333333333333',
      }),
    })

    renderWithQueryClient(
      <ConfigPanel
        node={{ block_key: "train.py:train",
          id: 'node-1',
          entrypoint: 'train',
          label: 'Train',
          file_path: 'train.py',
        }}
        onClose={() => {}}
        dagEdges={[]}
      />,
    )

    await openConfigTab(user)
    expect(screen.getByText('foo')).toBeInTheDocument()
    expect(screen.getByText('bar')).toBeInTheDocument()
    await user.click(screen.getByText('model'))
    expect(screen.getByText('4')).toBeInTheDocument()
    expect(screen.getByText('true')).toBeInTheDocument()
    expect(screen.getByText('[32, 64]')).toBeInTheDocument()
    expect(screen.queryByRole('textbox')).not.toBeInTheDocument()
    expect(screen.queryByRole('spinbutton')).not.toBeInTheDocument()
    expect(screen.queryByRole('button', { name: 'Save source config' })).not.toBeInTheDocument()
    expect(screen.queryByRole('button', { name: 'Discard' })).not.toBeInTheDocument()
    expect(screen.queryByText(/This config uses composition/)).not.toBeInTheDocument()
    expect(screen.queryByText(/Editing this source file/)).not.toBeInTheDocument()
    expect(screen.queryByText('RO')).not.toBeInTheDocument()
  })

  it('shows effective preview config read-only when no live writable backing exists', async () => {
    const user = userEvent.setup()

    mockUseDiscoveryOptional.mockReturnValue({
      target: {
        kind: 'attachment_collection',
        labId: 'lab-1',
        attachmentIds: [],
      },
      resolveBlockForNode: () => ({
        inputs: [],
        outputs: [],
        config: null,
        workspace_id: null,
        source_kind: 'attachment',
        attachment_id: null,
        repo_url: null,
      }),
      resolveBlockConfigEntry: () => null,
    })

    renderWithQueryClient(
      <ConfigPanel
        node={{ block_key: "train.py:train",
          id: 'node-1',
          entrypoint: 'train',
          label: 'Train',
          file_path: 'train.py',
        }}
        effectiveNode={{ block_key: "train.py:train",
          id: 'node-1',
          entrypoint: 'train',
          label: 'Train',
          file_path: 'train.py',
          config: { foo: 'preview-value' },
        }}
        onClose={() => {}}
        dagEdges={[]}
      />,
    )

    await openConfigTab(user)
    expect(screen.getByText('foo')).toBeInTheDocument()
    expect(screen.queryByText('RO')).not.toBeInTheDocument()
  })

  it('keeps effective session discovery read-only even when session source metadata is present', async () => {
    const user = userEvent.setup()

    mockUseDiscoveryOptional.mockReturnValue(null)

    renderWithQueryClient(
      <ConfigPanel
        node={{ block_key: "train.py:train",
          id: 'node-1',
          entrypoint: 'train',
          label: 'Train',
          file_path: 'train.py',
          code_ref: { repo_url: 'https://github.com/test/session.git' },
        }}
        discoveryOverride={{
          target: {
            kind: 'attachment_collection',
            labId: 'lab-1',
            attachmentIds: ['33333333-3333-3333-3333-333333333333'],
          },
          isLoading: false,
          sources: [{
            source_id: 'attachment:dddddddd-dddd-dddd-dddd-dddddddddddd',
            source_kind: 'attachment',
            workspace_id: '11111111-1111-1111-1111-111111111111',
            workspace_name: 'Session Repo',
            repo_url: 'https://github.com/test/session.git',
            attachment_id: '33333333-3333-3333-3333-333333333333',
            branch_name: 'planner/main',
            commit_sha: 'a'.repeat(40),
            is_dirty: false,
            availability: 'effective_published',
            availability_label: 'published snapshot',
            availability_tone: 'waiting',
            is_active: true,
            can_edit_config: false,
            sdk_versions: {},
          }],
          blocks: [{ block_key: "train.py:train",
            name: 'train',
            entrypoint: 'train',
            file_path: 'train.py',
            inputs: [],
            outputs: [],
            config: BLOCK_CONFIG_REF,
            description: null,
            language: 'python',
            source_id: 'attachment:dddddddd-dddd-dddd-dddd-dddddddddddd',
            source_kind: 'attachment',
            workspace_id: '11111111-1111-1111-1111-111111111111',
            workspace_name: 'Session Repo',
            repo_url: 'https://github.com/test/session.git',
            attachment_id: '33333333-3333-3333-3333-333333333333',
          }],
          configs: {},
          blockConfigs: {},
          configEntries: [],
          blockConfigEntries: [{
            entrypoint: 'train',
            config: { foo: 'bar' },
            config_ref: BLOCK_CONFIG_REF,
            source_id: 'attachment:dddddddd-dddd-dddd-dddd-dddddddddddd',
            source_kind: 'attachment',
            workspace_id: '11111111-1111-1111-1111-111111111111',
            workspace_name: 'Session Repo',
            repo_url: 'https://github.com/test/session.git',
            attachment_id: '33333333-3333-3333-3333-333333333333',
          }],
          gates: [],
          inspectors: [],
          configInspectors: [],
          errors: [],
          resolveBlockForNode: () => ({ block_key: "blocks/train.py:train",
            name: 'train',
            file_path: 'blocks/train.py',
            entrypoint: 'train',
            inputs: [],
            outputs: [],
            description: null,
            language: 'python',
            config: BLOCK_CONFIG_REF,
            workspace_id: '11111111-1111-1111-1111-111111111111',
            source_kind: 'attachment',
            attachment_id: '33333333-3333-3333-3333-333333333333',
            repo_url: 'https://github.com/test/session.git',
            source_id: 'attachment:dddddddd-dddd-dddd-dddd-dddddddddddd',
          }),
          resolveBlockMatches: () => [],
          resolveBlockConfigEntry: () => ({
            block_key: 'blocks/train.py:train',
            config: { foo: 'bar' },
            config_ref: BLOCK_CONFIG_REF,
            workspace_id: '11111111-1111-1111-1111-111111111111',
            workspace_name: 'Session Repo',
            source_kind: 'attachment',
            attachment_id: '33333333-3333-3333-3333-333333333333',
            source_id: 'attachment:dddddddd-dddd-dddd-dddd-dddddddddddd',
            repo_url: 'https://github.com/test/session.git',
          }),
        }}
        effectiveNode={{ block_key: "train.py:train",
          id: 'node-1',
          entrypoint: 'train',
          label: 'Train',
          file_path: 'train.py',
          code_ref: { repo_url: 'https://github.com/test/session.git' },
          config: { foo: 'preview-value' },
        }}
        onClose={() => {}}
        dagEdges={[]}
      />,
    )

    await openConfigTab(user)
    expect(screen.getByText('foo')).toBeInTheDocument()
    expect(screen.getByText('@ aaaaaaa')).toBeInTheDocument()
    expect(screen.queryByText('RO')).not.toBeInTheDocument()
  })

  it('shows a verified snapshot cue for readonly attachment discovery', async () => {
    const user = userEvent.setup()

    mockUseDiscoveryOptional.mockReturnValue(null)

    renderWithQueryClient(
      <ConfigPanel
        node={{ block_key: "train.py:train",
          id: 'node-1',
          entrypoint: 'train',
          label: 'Train',
          file_path: 'train.py',
          code_ref: { repo_url: 'https://github.com/test/workspace.git' },
        }}
        discoveryOverride={{
          target: {
            kind: 'attachment',
            labId: 'lab-1',
            attachmentId: '33333333-3333-3333-3333-333333333333',
          },
          isLoading: false,
          sources: [{
            ...READY_ATTACHMENT_SOURCE,
            repo_url: 'https://github.com/test/workspace.git',
            availability: 'effective_published',
            availability_label: 'verified snapshot',
            availability_tone: 'waiting',
            is_active: true,
            can_edit_config: false,
            sdk_versions: {},
          }],
          blocks: [{ block_key: "train.py:train",
            name: 'train',
            entrypoint: 'train',
            file_path: 'train.py',
            inputs: [],
            outputs: [],
            config: BLOCK_CONFIG_REF,
            description: null,
            language: 'python',
            source_id: 'attachment:33333333-3333-3333-3333-333333333333',
            source_kind: 'attachment',
            workspace_id: '11111111-1111-1111-1111-111111111111',
            workspace_name: 'Workspace',
            repo_url: 'https://github.com/test/workspace.git',
            attachment_id: '33333333-3333-3333-3333-333333333333',
          }],
          configs: {},
          blockConfigs: {},
          configEntries: [],
          blockConfigEntries: [{
            entrypoint: 'train',
            config: { foo: 'bar' },
            config_ref: BLOCK_CONFIG_REF,
            source_id: 'attachment:33333333-3333-3333-3333-333333333333',
            source_kind: 'attachment',
            workspace_id: '11111111-1111-1111-1111-111111111111',
            workspace_name: 'Workspace',
            repo_url: 'https://github.com/test/workspace.git',
            attachment_id: '33333333-3333-3333-3333-333333333333',
          }],
          gates: [],
          inspectors: [],
          configInspectors: [],
          errors: [],
          resolveBlockForNode: () => ({ block_key: "blocks/train.py:train",
            name: 'train',
            file_path: 'blocks/train.py',
            entrypoint: 'train',
            inputs: [],
            outputs: [],
            description: null,
            language: 'python',
            config: BLOCK_CONFIG_REF,
            workspace_id: '11111111-1111-1111-1111-111111111111',
            source_kind: 'attachment',
            attachment_id: '33333333-3333-3333-3333-333333333333',
            repo_url: 'https://github.com/test/workspace.git',
            source_id: 'attachment:33333333-3333-3333-3333-333333333333',
          }),
          resolveBlockMatches: () => [],
          resolveBlockConfigEntry: () => ({
            block_key: 'blocks/train.py:train',
            config: { foo: 'bar' },
            config_ref: BLOCK_CONFIG_REF,
            workspace_id: '11111111-1111-1111-1111-111111111111',
            workspace_name: 'Workspace',
            source_kind: 'attachment',
            attachment_id: '33333333-3333-3333-3333-333333333333',
            source_id: 'attachment:33333333-3333-3333-3333-333333333333',
            repo_url: 'https://github.com/test/workspace.git',
          }),
        }}
        effectiveNode={{ block_key: "train.py:train",
          id: 'node-1',
          entrypoint: 'train',
          label: 'Train',
          file_path: 'train.py',
          code_ref: { repo_url: 'https://github.com/test/workspace.git' },
          config: { foo: 'preview-value' },
        }}
        onClose={() => {}}
        dagEdges={[]}
      />,
    )

    await openConfigTab(user)
    expect(screen.getByText('foo')).toBeInTheDocument()
    expect(screen.getByText('@ aaaaaaa')).toBeInTheDocument()
    expect(screen.queryByText('RO')).not.toBeInTheDocument()
  })

  it('does not write through config entries whose source availability is missing', async () => {
    const user = userEvent.setup()

    mockUseDiscoveryOptional.mockReturnValue({
      target: {
        kind: 'attachment_collection',
        labId: 'lab-1',
        attachmentIds: ['33333333-3333-3333-3333-333333333333'],
      },
      sources: [],
      resolveBlockForNode: () => ({ block_key: "blocks/train.py:train",
        name: 'train',
        file_path: 'blocks/train.py',
        entrypoint: 'train',
        inputs: [],
        outputs: [],
        description: null,
        language: 'python',
        config: BLOCK_CONFIG_REF,
        workspace_id: '11111111-1111-1111-1111-111111111111',
        source_kind: 'attachment',
        attachment_id: '33333333-3333-3333-3333-333333333333',
        repo_url: 'https://github.com/test/session.git',
        source_id: 'attachment:eeeeeeee-eeee-eeee-eeee-eeeeeeeeeeee',
      }),
      resolveBlockMatches: () => [],
      resolveBlockConfigEntry: () => ({
        block_key: 'blocks/train.py:train',
        config: { foo: 'bar' },
        config_ref: BLOCK_CONFIG_REF,
        workspace_id: '11111111-1111-1111-1111-111111111111',
        workspace_name: 'Session Repo',
        source_kind: 'attachment',
        attachment_id: '33333333-3333-3333-3333-333333333333',
        source_id: 'attachment:eeeeeeee-eeee-eeee-eeee-eeeeeeeeeeee',
        repo_url: 'https://github.com/test/session.git',
      }),
    })

    renderWithQueryClient(
      <ConfigPanel
        node={{ block_key: "train.py:train",
          id: 'node-1',
          entrypoint: 'train',
          label: 'Train',
          file_path: 'train.py',
          code_ref: { repo_url: 'https://github.com/test/session.git' },
        }}
        effectiveNode={{ block_key: "train.py:train",
          id: 'node-1',
          entrypoint: 'train',
          label: 'Train',
          file_path: 'train.py',
          code_ref: { repo_url: 'https://github.com/test/session.git' },
          config: { foo: 'preview-value' },
        }}
        onClose={() => {}}
        dagEdges={[]}
      />,
    )

    await openConfigTab(user)
    expect(screen.getByText('foo')).toBeInTheDocument()
    expect(screen.queryByText('RO')).not.toBeInTheDocument()
  })

  it('shows the immutable compiled config for a Run instead of current discovery config', async () => {
    const user = userEvent.setup()

    renderWithQueryClient(
      <ConfigPanel
        node={{ block_key: "train.py:train",
          id: 'node-1',
          entrypoint: 'train',
          label: 'Train',
          file_path: 'train.py',
        }}
        executionPlanNode={runExecutionPlanNode({ compiled_only: 'snapshot' })}
        runId="run-1"
        onClose={() => {}}
        dagEdges={[]}
      />,
    )

    await openConfigTab(user)
    expect(screen.getByText('compiled_only')).toBeInTheDocument()
    expect(screen.queryByText('foo')).not.toBeInTheDocument()
    expect(screen.queryByRole('status')).not.toBeInTheDocument()
  })

  it('never falls back to live discovery when immutable Run details are unavailable', async () => {
    const user = userEvent.setup()
    const resolveBlockForNode = vi.fn(() => ({
      inputs: [{ name: 'live_input', type: 'LiveType', required: true }],
      outputs: ['live_output'],
      config: BLOCK_CONFIG_REF,
      secrets: ['LIVE_SECRET'],
      environment: { executable: ['python', 'live.py'], backends: ['process'] },
      source_id: READY_ATTACHMENT_SOURCE.source_id,
    }))
    const resolveBlockConfigEntry = vi.fn(() => ({
      block_key: 'blocks/train.py:train',
      config: { live_only: true },
      config_ref: BLOCK_CONFIG_REF,
      source_id: READY_ATTACHMENT_SOURCE.source_id,
      source_kind: 'attachment' as const,
      workspace_id: READY_ATTACHMENT_SOURCE.workspace_id,
      attachment_id: READY_ATTACHMENT_SOURCE.attachment_id,
    }))
    mockUseDiscoveryOptional.mockReturnValue({
      target: null,
      sources: [READY_ATTACHMENT_SOURCE],
      resolveBlockForNode,
      resolveBlockConfigEntry,
    })

    renderWithQueryClient(
      <ConfigPanel
        node={{ block_key: "train.py:train",
          id: 'node-1',
          entrypoint: 'train',
          label: 'Train',
          file_path: 'train.py',
        }}
        runId="run-1"
        onClose={() => {}}
        dagEdges={[]}
      />,
    )

    expect(resolveBlockForNode).not.toHaveBeenCalled()
    expect(resolveBlockConfigEntry).not.toHaveBeenCalled()
    expect(screen.getByText('Runtime details unavailable')).toBeInTheDocument()
    expect(screen.queryByText('LIVE_SECRET')).not.toBeInTheDocument()

    await openConfigTab(user)
    expect(screen.getByRole('status')).toHaveTextContent(
      'Immutable execution details are unavailable for this Run node.',
    )
    expect(screen.queryByText('live_only')).not.toBeInTheDocument()
    expect(screen.queryByText('No Hydra config ref set in @block()')).not.toBeInTheDocument()
  })

  it('shows config provenance recorded in the immutable Run plan', async () => {
    const user = userEvent.setup()
    const executionPlanNode = runExecutionPlanNode({ compiled_only: 'snapshot' })
    executionPlanNode.config_ref = BLOCK_CONFIG_REF

    renderWithQueryClient(
      <ConfigPanel
        node={{ block_key: "train.py:train",
          id: 'node-1',
          entrypoint: 'train',
          label: 'Train',
          file_path: 'train.py',
        }}
        executionPlanNode={executionPlanNode}
        runId="run-1"
        onClose={() => {}}
        dagEdges={[]}
      />,
    )

    expect(screen.queryByText('configs/blocks/train.yaml')).not.toBeInTheDocument()
    await openConfigTab(user)
    expect(screen.getByText('configs/blocks/train.yaml')).toBeInTheDocument()
    expect(screen.queryByText('No Hydra config ref set in @block()')).not.toBeInTheDocument()
  })

  it('renders a null Run config ref as no authored reference', async () => {
    const user = userEvent.setup()
    const executionPlanNode = runExecutionPlanNode({})
    executionPlanNode.config_ref = null

    renderWithQueryClient(
      <ConfigPanel
        node={{ block_key: "train.py:train",
          id: 'node-1',
          entrypoint: 'train',
          label: 'Train',
          file_path: 'train.py',
        }}
        executionPlanNode={executionPlanNode}
        runId="run-1"
        onClose={() => {}}
        dagEdges={[]}
      />,
    )

    await openConfigTab(user)
    expect(screen.getByText('No Hydra config ref set in @block()')).toBeInTheDocument()
  })

  it('uses immutable Run source facts and omits live input annotations', async () => {
    const user = userEvent.setup()
    const resolveBlockForNode = vi.fn(() => ({
      inputs: [{ name: 'batch_size', type: 'LiveInteger', required: true }],
      outputs: ['live_output'],
      config: BLOCK_CONFIG_REF,
      source_id: READY_ATTACHMENT_SOURCE.source_id,
    }))
    mockUseDiscoveryOptional.mockReturnValue({
      target: null,
      sources: [{
        ...READY_ATTACHMENT_SOURCE,
        repo_url: 'https://github.com/test/live.git',
        availability: 'effective_published',
      }],
      resolveBlockForNode,
      resolveBlockConfigEntry: vi.fn(() => ({
        block_key: 'blocks/train.py:train',
        config: { $include: ['live.yaml'], live_only: true },
        config_ref: BLOCK_CONFIG_REF,
        source_id: READY_ATTACHMENT_SOURCE.source_id,
        source_kind: 'attachment' as const,
        workspace_id: READY_ATTACHMENT_SOURCE.workspace_id,
        attachment_id: READY_ATTACHMENT_SOURCE.attachment_id,
      })),
    })
    mockUseRunAttemptIo.mockReturnValue({
      data: {
        run_id: 'run-1',
        attempt_id: 'attempt-1',
        inputs: [{
          name: 'batch_size',
          state: 'resolved',
          value: { kind: 'json', value: { kind: 'integer', decimal: '26' } },
        }],
        outputs: [],
      },
      isLoading: false,
      isError: false,
    })
    const executionPlanNode = runExecutionPlanNode({ compiled_only: 'snapshot' })
    executionPlanNode.code_ref = {
      repo_url: 'https://github.com/test/immutable.git',
      commit_sha: 'b'.repeat(40),
    }
    executionPlanNode.input_names = ['batch_size']

    renderWithQueryClient(
      <ConfigPanel
        node={{ block_key: "train.py:train",
          id: 'node-1',
          entrypoint: 'train',
          label: 'Train',
          file_path: 'train.py',
        }}
        executionPlanNode={executionPlanNode}
        runId="run-1"
        runAttemptId="attempt-1"
        onClose={() => {}}
        dagEdges={[]}
      />,
    )

    expect(resolveBlockForNode).not.toHaveBeenCalled()
    expect(screen.getByText('@ bbbbbbb')).toBeInTheDocument()
    expect(screen.getByText('https://github.com/test/immutable.git')).toBeInTheDocument()
    expect(screen.queryByText('https://github.com/test/live.git')).not.toBeInTheDocument()
    expect(screen.queryByText('configs/blocks/train.yaml')).not.toBeInTheDocument()

    await user.click(screen.getByRole('button', { name: 'I/O' }))
    expect(screen.getByText('batch_size')).toBeInTheDocument()
    expect(screen.getByText('26')).toBeInTheDocument()
    expect(screen.queryByText('LiveInteger')).not.toBeInTheDocument()
    expect(screen.queryByText('req')).not.toBeInTheDocument()
  })

  it('shows an empty compiled Run config as no parameters rather than unavailable', async () => {
    const user = userEvent.setup()

    mockUseDiscoveryOptional.mockReturnValue({
      target: null,
      sources: [READY_ATTACHMENT_SOURCE],
      resolveBlockForNode: () => ({
        inputs: [],
        outputs: [],
        config: null,
        workspace_id: '11111111-1111-1111-1111-111111111111',
        source_kind: 'attachment',
        source_id: 'attachment:33333333-3333-3333-3333-333333333333',
        attachment_id: '33333333-3333-3333-3333-333333333333',
        repo_url: null,
      }),
      resolveBlockConfigEntry: () => null,
    })

    renderWithQueryClient(
      <ConfigPanel
        node={{ block_key: "train.py:train",
          id: 'node-1',
          entrypoint: 'train',
          label: 'Train',
          file_path: 'train.py',
        }}
        executionPlanNode={runExecutionPlanNode({})}
        onClose={() => {}}
        dagEdges={[]}
      />,
    )

    await openConfigTab(user)
    expect(screen.getByText('No Hydra config ref set in @block()')).toBeInTheDocument()
    expect(screen.getByText('No configuration parameters')).toBeInTheDocument()
    expect(screen.queryByRole('status')).not.toBeInTheDocument()
  })

  it('shows exact attempt values on the Run I/O surface', async () => {
    const user = userEvent.setup()
    mockUseRunAttemptIo.mockReturnValue({
      data: {
        run_id: 'run-1',
        attempt_id: 'attempt-1',
        inputs: [{
          name: 'batch_size',
          state: 'resolved',
          value: { kind: 'json', value: { kind: 'integer', decimal: '26' } },
        }],
        outputs: [{ name: 'result', state: 'unresolved' }],
      },
      isLoading: false,
      isError: false,
    })

    renderWithQueryClient(
      <ConfigPanel
        node={{ block_key: "train.py:train",
          id: 'runtime-child-1',
          entrypoint: 'train',
          label: 'Runtime child',
          file_path: 'train.py',
        }}
        executionPlanNode={runExecutionPlanNode({})}
        onClose={() => {}}
        dagEdges={[]}
        runId="run-1"
        runAttemptId="attempt-1"
      />,
    )

    await user.click(screen.getByRole('button', { name: 'I/O' }))
    expect(screen.getByText('batch_size')).toBeInTheDocument()
    expect(screen.getByText('26')).toBeInTheDocument()
    expect(screen.getByText('result')).toBeInTheDocument()
    expect(screen.getByText('Awaiting output')).toBeInTheDocument()
  })

  it('shows a blocked read-only state when the authored source is unavailable', async () => {
    const user = userEvent.setup()

    mockUseDiscoveryOptional.mockReturnValue({
      target: {
        kind: 'attachment_collection',
        labId: 'lab-1',
        attachmentIds: [],
      },
      resolveBlockForNode: () => ({
        inputs: [],
        outputs: [],
        config: null,
        workspace_id: null,
        source_kind: 'attachment',
        attachment_id: null,
        repo_url: null,
      }),
      resolveBlockConfigEntry: () => null,
    })

    renderWithQueryClient(
      <ConfigPanel
        node={{ block_key: "train.py:train",
          id: 'node-1',
          entrypoint: 'train',
          label: 'Train',
          file_path: 'train.py',
        }}
        onClose={() => {}}
        dagEdges={[]}
      />,
    )

    await openConfigTab(user)
    expect(screen.getByRole('status')).toHaveTextContent(
      'Effective config is unavailable because Athena could not resolve the authored source for this node.',
    )
    expect(screen.queryByRole('button', { name: 'Save source config' })).not.toBeInTheDocument()
  })
})
