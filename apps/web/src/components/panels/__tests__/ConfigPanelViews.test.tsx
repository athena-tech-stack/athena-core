import type { ComponentProps } from 'react'
import { fireEvent, render, screen } from '@testing-library/react'
import { beforeEach, describe, expect, it, vi } from 'vitest'

import type { RunExecutionPlanNode, RunGraphNode } from '@/types'
import { ConfigPanelConfigTab } from '../ConfigPanelViews'

const { mockUseRunAttemptIo, mockUseRunNodeSessions } = vi.hoisted(() => ({
  mockUseRunAttemptIo: vi.fn(),
  mockUseRunNodeSessions: vi.fn(),
}))

vi.mock('@/api/hooks', () => ({
  useRunAttemptIo: mockUseRunAttemptIo,
  useRunNodeSessions: mockUseRunNodeSessions,
}))

function baseProps(
  overrides: Partial<ComponentProps<typeof ConfigPanelConfigTab>> = {},
): ComponentProps<typeof ConfigPanelConfigTab> {
  return {
    configDisplayMode: 'resolved',
    blockedConfigMessage: 'Configuration unavailable',
    configEntries: [],
    nodeInputNames: [],
    nodeOutputs: [],
    getInputSpec: vi.fn(() => undefined),
    executionPlanNode: null,
    selectedGraphNode: null,
    selectedNodeId: 'node-1',
    selectedNodeLabel: 'Map candidates',
    runtimeChildCount: null,
    runtimeNodeStatus: null,
    runtimeEnvironment: null,
    runtimeSecrets: [],
    runtimeCodeSource: null,
    runId: null,
    runAttemptId: undefined,
    runIsTerminal: false,
    runSessionTargetId: null,
    ...overrides,
  }
}

function executionPlanNode(
  overrides: Partial<RunExecutionPlanNode> = {},
): RunExecutionPlanNode {
  return { block_key: "workflows.py:map_candidates",
    role: 'expander',
    kind: 'map',
    label: 'Map candidates',
    entrypoint: 'map_candidates',
    file_path: 'workflows.py',
    code_ref: {
      repo_url: 'https://github.com/athena-tech-stack/example',
      commit_sha: 'b'.repeat(40),
    },
    environment: null,
    config: {},
    secrets: [],
    policy: {},
    ...overrides,
  }
}

describe('ConfigPanelConfigTab', () => {
  beforeEach(() => {
    vi.clearAllMocks()
    mockUseRunAttemptIo.mockReturnValue({
      data: undefined,
      isLoading: false,
      isError: false,
      refetch: vi.fn(),
    })
    mockUseRunNodeSessions.mockReturnValue({
      data: { sessions: [] },
      isLoading: false,
      isError: false,
      refetch: vi.fn(),
    })
  })

  it('renders the canonical runtime environment and exact source references', () => {
    render(
      <ConfigPanelConfigTab
        {...baseProps({
          runtimeEnvironment: {
            executable: ['uv', 'run', 'python', 'worker entry.py'],
            backends: ['process', 'docker', 'kubernetes'],
            image: 'ghcr.io/athena/worker:latest',
            image_spec: {
              kind: 'dockerfile',
              dockerfile: 'docker/Worker.Dockerfile',
              context: '.',
              target: 'runtime',
              platform: 'linux/amd64',
              build_args: { PYTHON_VERSION: '3.13' },
            },
            resources: {
              cpu: '2',
              memory: '8Gi',
              shared_memory: '2Gi',
              ephemeral_storage: '20Gi',
              gpu: 2,
              gpu_memory: '24Gi',
              accelerator_class: 'nvidia-l4',
            },
            env: { TOKENIZERS_PARALLELISM: 'false' },
          },
          runtimeSecrets: ['MODEL_TOKEN'],
          runtimeCodeSource: {
            codeRef: {
              repo_url: 'https://github.com/athena-tech-stack/example',
              commit_sha: 'b'.repeat(40),
            },
            sourceBranch: 'candidate/runtime',
            targetBranch: 'main',
            targetCommitSha: 'a'.repeat(40),
          },
        })}
      />,
    )

    const executable = screen.getByText('uv run python "worker entry.py"')
    expect(executable).not.toHaveClass('text-athena-400')
    expect(executable.closest('dd')).toHaveClass('text-fg')
    expect(screen.getByText('Process')).toBeInTheDocument()
    expect(screen.getByText('Docker')).toBeInTheDocument()
    expect(screen.getByText('Kubernetes')).toBeInTheDocument()
    const dockerfile = screen.getByText('docker/Worker.Dockerfile')
    expect(dockerfile).not.toHaveClass('text-athena-400')
    expect(dockerfile.closest('dd')).toHaveClass('text-fg')
    expect(screen.getByText('runtime')).toBeInTheDocument()
    expect(screen.getByText('linux/amd64')).toBeInTheDocument()
    expect(screen.getByText('PYTHON_VERSION').parentElement).toHaveTextContent('3.13')
    expect(screen.getByText('Shared memory').parentElement).toHaveTextContent('2Gi')
    expect(screen.getByText('Ephemeral storage').parentElement).toHaveTextContent('20Gi')
    expect(screen.getByText('GPUs').parentElement).toHaveTextContent('2')
    expect(screen.getByText('Accelerator').parentElement).toHaveTextContent('nvidia-l4')
    expect(screen.getByText('TOKENIZERS_PARALLELISM').parentElement).toHaveTextContent('false')
    expect(screen.getByText('MODEL_TOKEN')).toBeInTheDocument()
    const branch = screen.getByRole('link', { name: 'Open branch candidate/runtime' })
    expect(branch).toHaveClass('text-athena-400')
    expect(branch).toHaveAttribute(
      'href',
      'https://github.com/athena-tech-stack/example/tree/candidate/runtime',
    )
    const createPullRequest = screen.getByRole('link', {
      name: 'Create pull request from candidate/runtime into main',
    })
    expect(createPullRequest).toHaveClass('text-athena-400')
    expect(createPullRequest).toHaveAttribute(
      'href',
      'https://github.com/athena-tech-stack/example/compare/main...candidate%2Fruntime?expand=1',
    )
    expect(screen.getByRole('link', { name: /Compare commit bbbbbbbbbbbb/ })).toHaveAttribute(
      'href',
      `https://github.com/athena-tech-stack/example/compare/${'a'.repeat(40)}...${'b'.repeat(40)}`,
    )
  })

  it('renders configuration values, blocked, and empty states', () => {
    const props = baseProps({
      configDisplayMode: 'source_readonly',
      configEntries: [['learning_rate', 0.01]],
    })
    const { rerender } = render(<ConfigPanelConfigTab {...props} />)
    fireEvent.click(screen.getByRole('button', { name: 'Config' }))

    expect(screen.getByText('No Hydra config ref set in @block()')).toBeInTheDocument()
    expect(screen.getByText('learning_rate')).toBeInTheDocument()
    expect(screen.getByText('0.01')).toBeInTheDocument()
    expect(screen.queryByRole('textbox')).not.toBeInTheDocument()
    expect(screen.queryByRole('spinbutton')).not.toBeInTheDocument()

    rerender(
      <ConfigPanelConfigTab
        {...baseProps({
          configDisplayMode: 'blocked',
          blockedConfigMessage: 'Preview is unavailable',
        })}
      />,
    )
    expect(screen.getByRole('status')).toHaveTextContent('Preview is unavailable')

    rerender(<ConfigPanelConfigTab {...baseProps()} />)
    expect(screen.getByText('No configuration parameters')).toBeInTheDocument()
  })

  it('keeps Hydra config provenance in the Config tab', () => {
    render(
      <ConfigPanelConfigTab
        {...baseProps({
          configSourcePath: 'configs/blocks/train.yaml',
          configSourceIncludes: ['defaults.yaml'],
        })}
      />,
    )

    expect(screen.queryByText('configs/blocks/train.yaml')).not.toBeInTheDocument()
    fireEvent.click(screen.getByRole('button', { name: 'Config' }))

    expect(screen.getByRole('heading', { name: 'Source config' })).toBeInTheDocument()
    expect(screen.getByText('File')).toBeInTheDocument()
    expect(screen.getByText('configs/blocks/train.yaml')).toBeInTheDocument()
    expect(screen.getByText('1 included file')).toBeInTheDocument()
    expect(screen.queryByText('No Hydra config ref set in @block()')).not.toBeInTheDocument()
  })

  it('hides Config for expander roles and resets an active Config view', () => {
    const leafNode: RunGraphNode = {
      id: 'train',
      label: 'Train',
      role: 'leaf',
    }
    const expanderNode: RunGraphNode = {
      id: 'map-candidates',
      label: 'Map candidates',
      role: 'expander',
      kind: 'map',
      visual_kind: 'map',
    }
    const { rerender } = render(
      <ConfigPanelConfigTab {...baseProps({ selectedGraphNode: leafNode })} />,
    )

    fireEvent.click(screen.getByRole('button', { name: 'Config' }))
    expect(screen.getByRole('heading', { name: 'Source config' })).toBeInTheDocument()

    rerender(
      <ConfigPanelConfigTab {...baseProps({ selectedGraphNode: expanderNode })} />,
    )

    expect(screen.queryByRole('button', { name: 'Config' })).not.toBeInTheDocument()
    expect(screen.queryByRole('heading', { name: 'Source config' })).not.toBeInTheDocument()
    expect(screen.getByText('Runtime details unavailable')).toBeInTheDocument()
  })

  it('keeps Config and Body on an adaptive leaf with runtime children', () => {
    render(
      <ConfigPanelConfigTab
        {...baseProps({
          executionPlanNode: executionPlanNode({ role: 'leaf', config_ref: null, kind: undefined }),
          runtimeChildCount: 2,
        })}
      />,
    )

    expect(screen.getByRole('button', { name: 'Config' })).toBeInTheDocument()
    expect(screen.getByRole('button', {
      name: 'Body, 2 materialized child nodes',
    })).toBeInTheDocument()
  })

  it('shows authored bindings and declared empty I/O without inventing values', () => {
    const graphNode: RunGraphNode = {
      id: 'train',
      label: 'Train',
      role: 'leaf',
      input_exprs: [
        { name: 'dataset', value: { type: 'input_ref', name: 'training_data' } },
      ],
    }
    const { rerender } = render(
      <ConfigPanelConfigTab
        {...baseProps({
          selectedGraphNode: graphNode,
          nodeOutputs: ['model'],
          getInputSpec: (name) => name === 'dataset'
            ? { type: 'Dataset', required: true }
            : undefined,
        })}
      />,
    )
    fireEvent.click(screen.getByRole('button', { name: 'I/O' }))
    expect(screen.getByText('dataset').tagName).toBe('DT')
    expect(screen.getByText('Dataset')).toBeInTheDocument()
    expect(screen.getByText('req')).toBeInTheDocument()
    expect(screen.getByText('inputs.training_data')).toBeInTheDocument()
    const outputName = screen.getByText('model')
    expect(outputName.tagName).toBe('DT')
    expect(outputName.nextElementSibling).toBeEmptyDOMElement()
    expect(screen.queryByText('Declared output')).not.toBeInTheDocument()

    rerender(<ConfigPanelConfigTab {...baseProps()} />)
    expect(screen.getByText('No inputs')).toBeInTheDocument()
    expect(screen.getByText('No outputs')).toBeInTheDocument()
  })

  it('distinguishes active attempt I/O failures from pending reads', () => {
    const runProps = baseProps({
      runId: 'run-1',
      runAttemptId: 'attempt-1',
      nodeInputNames: ['dataset'],
      nodeOutputs: ['model'],
      getInputSpec: () => ({ type: 'Dataset', required: true }),
    })
    mockUseRunAttemptIo.mockReturnValue({
      data: undefined,
      isLoading: true,
      isError: false,
      refetch: vi.fn(),
    })
    const { rerender } = render(<ConfigPanelConfigTab {...runProps} />)
    fireEvent.click(screen.getByRole('button', { name: 'I/O' }))
    expect(screen.getByRole('status', { name: 'Loading run I/O' })).toBeInTheDocument()
    expect(screen.queryByText('Loading run I/O…')).not.toBeInTheDocument()

    mockUseRunAttemptIo.mockReturnValue({
      data: undefined,
      isLoading: false,
      isError: true,
      refetch: vi.fn(),
    })
    rerender(<ConfigPanelConfigTab {...runProps} />)
    expect(screen.getByText('Run I/O unavailable.')).toBeInTheDocument()
    expect(screen.getByRole('button', { name: 'Retry' })).toBeInTheDocument()
    expect(screen.queryByRole('status', { name: 'Loading run I/O' })).not.toBeInTheDocument()

    mockUseRunAttemptIo.mockReturnValue({
      data: undefined,
      isLoading: false,
      isError: false,
      refetch: vi.fn(),
    })
    rerender(<ConfigPanelConfigTab {...runProps} />)
    expect(screen.getByRole('status', { name: 'Loading run I/O' })).toBeInTheDocument()
    expect(screen.queryByText('dataset')).not.toBeInTheDocument()
  })

  it('distinguishes unresolved Run inputs from outputs', () => {
    mockUseRunAttemptIo.mockReturnValue({
      data: {
        run_id: 'run-1',
        attempt_id: 'attempt-1',
        inputs: [{ name: 'dataset', state: 'unresolved' }],
        outputs: [{ name: 'model', state: 'unresolved' }],
      },
      isLoading: false,
      isError: false,
      refetch: vi.fn(),
    })

    render(<ConfigPanelConfigTab {...baseProps({
      runId: 'run-1',
      runAttemptId: 'attempt-1',
    })} />)
    fireEvent.click(screen.getByRole('button', { name: 'I/O' }))

    expect(screen.getByText('Awaiting resolution')).toBeInTheDocument()
    expect(screen.getByText('Awaiting output')).toBeInTheDocument()
  })

  it('lets a terminal run retry a failed first attempt I/O load', () => {
    const refetch = vi.fn()
    mockUseRunAttemptIo.mockReturnValue({
      data: undefined,
      isLoading: false,
      isError: true,
      refetch,
    })
    render(
      <ConfigPanelConfigTab
        {...baseProps({
          runId: 'run-1',
          runAttemptId: 'attempt-1',
          runIsTerminal: true,
        })}
      />,
    )

    fireEvent.click(screen.getByRole('button', { name: 'I/O' }))
    expect(screen.getByText('Run I/O unavailable.')).toBeInTheDocument()
    fireEvent.click(screen.getByRole('button', { name: 'Retry' }))
    expect(refetch).toHaveBeenCalledOnce()
  })

  it('keeps the last run I/O snapshot visible when polling fails', () => {
    mockUseRunAttemptIo.mockReturnValue({
      data: {
        run_id: 'run-1',
        attempt_id: 'attempt-1',
        inputs: [{
          name: 'dataset',
          state: 'resolved',
          value: { kind: 'json', value: 'cached-input' },
        }],
        outputs: [{
          name: 'model',
          state: 'resolved',
          value: { kind: 'json', value: 'cached-output' },
        }],
      },
      isLoading: false,
      isError: true,
      refetch: vi.fn(),
    })

    render(<ConfigPanelConfigTab {...baseProps({
      runId: 'run-1',
      runAttemptId: 'attempt-1',
    })} />)
    fireEvent.click(screen.getByRole('button', { name: 'I/O' }))

    expect(screen.queryByRole('alert')).not.toBeInTheDocument()
    expect(screen.getByText('"cached-input"')).toBeInTheDocument()
    expect(screen.getByText('"cached-output"')).toBeInTheDocument()
  })

  it('renders expander metadata and recursively drills into a projected static body', () => {
    const onDrillInto = vi.fn()
    const graphNode: RunGraphNode = {
      id: 'map-candidates',
      label: 'Map candidates',
      role: 'expander',
      kind: 'map',
      visual_kind: 'map',
      expander: {
        item_arg: 'candidate',
        workflow_key: 'workflows.py:evaluate',
        collection: { type: 'input_ref', name: 'candidates' },
        condition: { type: 'literal', value: true },
        limits: { max_items: 20 },
      },
      inline_bodies: [{
        label: 'body',
        graph: {
          nodes: [{
            id: 'branch',
            label: 'Choose path',
            role: 'expander',
            visual_kind: 'branch',
            inline_bodies: [{ label: 'then', graph: { nodes: [] } }],
          }],
        },
      }],
    }
    render(
      <ConfigPanelConfigTab
        {...baseProps({ selectedGraphNode: graphNode, onDrillInto })}
      />,
    )
    expect(screen.queryByRole('button', { name: 'Config' })).not.toBeInTheDocument()
    fireEvent.click(screen.getByRole('button', { name: 'Body' }))

    expect(screen.getByText('inputs.candidates')).toBeInTheDocument()
    expect(screen.getByText('candidate')).toBeInTheDocument()
    expect(screen.getByText('workflows.py:evaluate')).toBeInTheDocument()
    expect(screen.getByText('{"max_items":20}')).toBeInTheDocument()
    expect(screen.getByText('Choose path')).toBeInTheDocument()
    expect(screen.getByText('empty')).toBeInTheDocument()
    fireEvent.click(screen.getByRole('button', { name: 'Expand' }))
    expect(onDrillInto).toHaveBeenCalledWith({
      kind: 'static',
      graph: graphNode.inline_bodies?.[0].graph,
      label: 'Map candidates',
    })
  })

  it('explains an empty runtime fan-out and opens a materialized one', () => {
    const onDrillInto = vi.fn()
    const planNode = executionPlanNode()
    const props = baseProps({
      executionPlanNode: planNode,
      runtimeChildCount: 0,
      runtimeNodeStatus: 'skipped',
      onDrillInto,
    })
    const { rerender } = render(<ConfigPanelConfigTab {...props} />)
    fireEvent.click(screen.getByRole('button', { name: /^Body/ }))
    expect(screen.getByText(/Skipped — an upstream step failed/)).toBeInTheDocument()
    expect(screen.getByText('Expand')).toHaveAttribute('aria-disabled', 'true')

    rerender(
      <ConfigPanelConfigTab
        {...baseProps({
          executionPlanNode: planNode,
          runtimeChildCount: 2,
          runtimeNodeStatus: 'succeeded',
          onDrillInto,
        })}
      />,
    )
    fireEvent.click(screen.getByRole('button', { name: 'Expand' }))
    expect(onDrillInto).toHaveBeenCalledWith({
      kind: 'runtime',
      parentNodeId: 'node-1',
      label: 'Map candidates',
    })
  })

  it('preserves cached sessions through refresh errors and routes Session and Agent actions separately', () => {
    const onOpenSessionSurface = vi.fn()
    const onOpenAgentSurface = vi.fn()
    mockUseRunNodeSessions.mockReturnValue({
      data: {
        sessions: [{
          id: 'session-1',
          title: '  ',
          created_at: '2026-08-01T00:00:00Z',
          last_activity: '2026-08-01T00:01:00Z',
          agent_count: 1,
          agents: [{
            id: 'agent-1',
            ordinal: 1,
            display_name: 'Agent 1',
            starter_preview: 'Inspect candidate',
            is_open: false,
            created_at: '2026-08-01T00:00:00Z',
          }],
        }],
      },
      isLoading: false,
      isError: true,
      refetch: vi.fn(),
    })
    render(
      <ConfigPanelConfigTab
        {...baseProps({
          runId: 'run-1',
          selectedNodeId: 'node-1',
          runSessionTargetId: 'run-session',
          onOpenSessionSurface,
          onOpenAgentSurface,
        })}
      />,
    )
    fireEvent.click(screen.getByRole('button', { name: /^Sessions/ }))
    expect(screen.queryByRole('alert')).not.toBeInTheDocument()

    fireEvent.click(screen.getByRole('button', { name: 'Open run session' }))
    expect(onOpenSessionSurface).toHaveBeenCalledWith({
      sessionId: 'run-session',
    })
    fireEvent.click(screen.getByRole('button', { name: 'Open session Untitled session' }))
    expect(onOpenSessionSurface).toHaveBeenCalledWith({
      sessionId: 'session-1',
    })
    expect(onOpenAgentSurface).not.toHaveBeenCalled()

    const expand = screen.getByRole('button', { name: 'Expand Untitled session' })
    fireEvent.click(expand)
    expect(screen.getByText('1. Inspect candidate')).toBeInTheDocument()
    fireEvent.click(screen.getByRole('button', { name: '1. Inspect candidate' }))
    expect(onOpenAgentSurface).toHaveBeenCalledWith({
      sessionId: 'session-1', agentId: 'agent-1', controller: { runId: 'run-1', nodeId: 'node-1' },
    })
    expect(onOpenSessionSurface).toHaveBeenCalledTimes(2)
    fireEvent.click(screen.getByRole('button', { name: 'Collapse Untitled session' }))
    expect(screen.queryByText('1. Inspect candidate')).not.toBeInTheDocument()
  })

  it('keeps Sessions absent when a terminal run has no session snapshot', () => {
    const refetch = vi.fn()
    mockUseRunNodeSessions.mockReturnValue({
      data: undefined,
      isLoading: false,
      isError: true,
      refetch,
    })
    render(
      <ConfigPanelConfigTab
        {...baseProps({
          runId: 'run-1',
          runIsTerminal: true,
          onOpenSessionSurface: vi.fn(),
          onOpenAgentSurface: vi.fn(),
        })}
      />,
    )

    expect(screen.queryByRole('button', { name: /^Sessions/ })).not.toBeInTheDocument()
    expect(screen.queryByText('Sessions unavailable.')).not.toBeInTheDocument()
    expect(refetch).not.toHaveBeenCalled()
  })

  it('gives a custom agent title non-shrinking priority over a long starter preview', () => {
    mockUseRunNodeSessions.mockReturnValue({
      data: {
        sessions: [{
          id: 'session-1',
          title: 'Circle packing G1',
          created_at: '2026-08-01T00:00:00Z',
          last_activity: '2026-08-01T00:01:00Z',
          agent_count: 1,
          agents: [{
            id: 'agent-1',
            ordinal: 1,
            display_name: 'Constructive',
            starter_preview: 'Your writable attachment ID is c1bc3700 and you should inspect the solver',
            is_open: true,
            created_at: '2026-08-01T00:00:00Z',
          }],
        }],
      },
      isLoading: false,
      isError: false,
      refetch: vi.fn(),
    })

    render(
      <ConfigPanelConfigTab
        {...baseProps({
          runId: 'run-1',
          selectedNodeId: 'node-1',
          onOpenSessionSurface: vi.fn(),
          onOpenAgentSurface: vi.fn(),
        })}
      />,
    )

    fireEvent.click(screen.getByRole('button', { name: /^Sessions/ }))
    fireEvent.click(screen.getByRole('button', { name: 'Expand Circle packing G1' }))

    const title = screen.getByText('Constructive')
    const preview = screen.getByText('Your writable attachment ID is c1bc3700 and you should inspect the solver')
    expect(title.parentElement).toHaveClass('items-baseline')
    expect(title).toHaveClass('flex-shrink-0', 'max-w-[60%]', 'truncate')
    expect(preview).toHaveClass('flex-1', 'min-w-0', 'truncate')
  })
})
