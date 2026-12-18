import { api } from '@/api/client'
import { defaultExecutionPolicies } from '@/test/runPolicies'
import { useState, type ReactNode } from 'react'
import { describe, expect, it, vi } from 'vitest'
import { fireEvent, render, screen, waitFor } from '@testing-library/react'
import userEvent from '@testing-library/user-event'

import DagCanvas from '../DagCanvas'
import type { NodeExecutionPresentation } from '../nodePresentation'
import type {
  HoldInfo,
  PauseGateInfo,
  RunGraphProjection,
  RunInspect,
  RunAttemptProjection,
  RunStatus,
} from '@/types'

vi.mock('@xyflow/react', () => ({
  ReactFlow: ({
    nodes = [],
    edges = [],
    children,
    onNodeClick,
  }: {
    nodes?: Array<{ id: string; data: Record<string, unknown> }>
    edges?: Array<{ id: string; animated: boolean; markerEnd: { color: string }; style: { stroke: string; strokeDasharray?: string } }>
    children?: ReactNode
    onNodeClick?: (event: unknown, node: { id: string; data: Record<string, unknown> }) => void
  }) => (
    <div data-testid="react-flow">
      {nodes.map((node) => (
        <button
          key={node.id}
          type="button"
          data-testid={`node-${node.id}`}
          data-status={(node.data.execution as NodeExecutionPresentation)?.status}
          data-phase={(node.data.execution as NodeExecutionPresentation)?.phase}
          data-resolution={(node.data.execution as NodeExecutionPresentation)?.resolution?.kind}
          data-color={(node.data.execution as NodeExecutionPresentation)?.color}
          data-child-count={String(node.data.childCount ?? '')}
          data-recovery={JSON.stringify(node.data.recovery)}
          data-inputs={JSON.stringify(node.data.inputs ?? null)}
          onClick={(event) => onNodeClick?.(event, node)}
        />
      ))}
      {nodes.filter(node => node.data.heldInfo).map(node => (
        <button key={node.id} type="button" onClick={() => {
          const release = node.data.onReleaseNode as (id: string) => void
          release(node.id)
        }}>Release {node.id}</button>
      ))}
      {edges.map((edge) => <div key={edge.id} data-testid={`edge-${edge.id}`}
        data-active={edge.animated} data-color={edge.style.stroke} data-marker-color={edge.markerEnd.color} data-dash={edge.style.strokeDasharray} />)}
      {children}
    </div>
  ),
  Background: () => <div data-testid="react-flow-background" />,
  Controls: () => <div data-testid="react-flow-controls" />,
  MiniMap: () => <div data-testid="react-flow-minimap" />,
  useNodesState: (initial: unknown[]) => {
    const [nodes, setNodes] = useState(initial)
    return [nodes, setNodes, vi.fn()]
  },
  useEdgesState: (initial: unknown[]) => {
    const [edges, setEdges] = useState(initial)
    return [edges, setEdges, vi.fn()]
  },
  MarkerType: { ArrowClosed: 'arrow-closed' },
}))

vi.mock('../WorkflowNode', () => ({
  default: () => <div data-testid="block-node" />,
}))

vi.mock('@/api/hooks', () => ({
  useLatestProgress: () => ({ data: null }),
}))

vi.mock('@/components/panels/ConfigPanel', () => ({
  default: ({
    node,
    effectiveNode,
    attempt,
  }: {
    node: { id: string } | null
    effectiveNode?: { id: string } | null
    attempt?: { id: string } | null
  }) => (
    node
      ? <div data-testid="config-panel-effective-node" data-attempt={attempt?.id}>{effectiveNode?.id ?? 'missing'}</div>
      : null
  ),
}))

vi.mock('@/context/AgentAttachmentContext', () => ({
  useAgentAttachmentsOptional: () => null,
}))

const dagSpec: RunGraphProjection = {
  interface_inputs: [
    { name: 'count', type: 'int', required: true },
  ],
  nodes: [
    { block_key: "blocks/step1.py:Step1",
      id: 'step1',
      file_path: 'blocks/step1.py',
      entrypoint: 'Step1',
      label: 'Step 1',
      config: {},
    },
  ],
  edges: [],
}

function renderCanvas({
  runStatus = 'running',
  heldNodes = null,
  pauseGate = null,
  attempts = [],
  runInspect,
}: {
  runStatus?: RunStatus
  heldNodes?: Record<string, HoldInfo> | null
  pauseGate?: PauseGateInfo | null
  attempts?: RunAttemptProjection[]
  runInspect?: RunInspect
} = {}) {
  return render(
    <DagCanvas
      dagSpec={dagSpec}
      runInspect={runInspect}
      attempts={attempts}
      runId="run-1"
      runStatus={runStatus}
      heldNodes={heldNodes}
      pauseGate={pauseGate}
    />
  )
}

function attempt(status: string): RunAttemptProjection {
  return {
    id: `attempt-${status}`,
    node_id: 'step1',
    attempt_number: 1,
    recovery: { system_retry_count: 0, block_retry_count: 0, retry_count: 0, history_complete: true, retries: [] },
    status,
    started_at: null,
    completed_at: null,
    error_message: null,
    created_at: '2026-03-21T00:00:00Z',
    resolution: 'executed',
    source_run_id: null,
  }
}

function buildRunInspect(): RunInspect {
  return {
    id: 'run-1',
    lab_id: 'lab-1',
    launch_source: {
      kind: 'attachment',
      attachment_id: 'attachment-1',
      workspace_id: 'workspace-1',
      authoring_context_id: 'context-1',
      repo_id: 'github.com/test/athena',
      repo_url: 'https://github.com/test/athena',
      branch_name: 'main',
      revision: {
        state: 'published',
        commit_sha: 'basecmt-1234',
      },
    },
    source_branch_seed_name: null,
    launch_session_id: null,
    principal_user_id: 'user-1',
    principal_display_name: null,
    name: 'Run 1',
    run_number: 1,
    workflow_key: 'workflows/train.py:run',
    node_count: 1,
    status: 'running',
    is_terminal: false,
    started_at: null,
    completed_at: null,
    error_message: null,
    created_at: '2026-03-21T00:00:00Z',
    graph: {
      nodes: [
        { block_key: "blocks/step1.py:Step1",
          id: 'step1',
          label: 'Step 1',
          entrypoint: 'Step1',
          file_path: 'blocks/step1.py',
        },
      ],
      edges: [],
    },
    attempts: [],
    placement: null,
    held_nodes: null,
    pause_gate: null,
    lifecycle: {
      display_status: 'running',
      display_label: 'Running',
      display_tone: 'active',
      capabilities: {
        can_start: false,
        can_pause: true,
        can_resume: false,
        can_kill: true,
      },
      blocked_reason: null,
    },
    execution_plan_id: 'plan-1',
    execution_plan_payload: {
      workflow_spec: {
        interface: { inputs: [], outputs: [] },
        ir: { nodes: [], outputs: {} },
      },
      input_values: {},
      root_code_ref: {
        repo_url: 'https://github.com/test/athena',
        commit_sha: 'basecmt-1234',
      },
      execution_policies: defaultExecutionPolicies,
      execution: {
        step1: {
          role: 'leaf',
          block_key: 'blocks/step1.py:Step1',
          label: 'Step 1',
          file_path: 'blocks/step1.py',
          entrypoint: 'Step1',
          code_ref: {
            repo_url: 'https://github.com/test/athena',
            commit_sha: 'basecmt-1234',
          },
          environment: {},
          config: { learning_rate: 0.01 },
          secrets: [],
          policy: {},
        },
      },
    },
    runtime_child_projections: {},
    execution_attempts: [],
  }
}

describe('DagCanvas', () => {
  it('refreshes recovery when the same logical attempt is redispatched', () => {
    const firstAttempt = attempt('running')
    const view = render(<DagCanvas dagSpec={dagSpec} attempts={[firstAttempt]} runId="run-1" runStatus="running" />)
    const recovery = {
      system_retry_count: 1,
      block_retry_count: 0, retry_count: 1,
      history_complete: true,
      retries: [{ number: 1, category: 'system' as const, at: '2026-10-13T16:28:00Z', reason: 'Endpoint lost', backend: null, details: null }],
    }
    view.rerender(<DagCanvas dagSpec={dagSpec} attempts={[{ ...firstAttempt, recovery }]} runId="run-1" runStatus="running" />)
    expect(screen.getByTestId('node-step1')).toHaveAttribute('data-recovery', JSON.stringify(recovery))
  })

  it('takes status, resolution, and details from the same newest attempt regardless of input order', async () => {
    renderCanvas({ attempts: [
      { ...attempt('succeeded'), id: 'new', attempt_number: 2, resolution: 'cached' },
      { ...attempt('running'), id: 'old', attempt_number: 1, resolution: 'executed' },
    ] })
    expect(screen.getByTestId('node-step1')).toHaveAttribute('data-status', 'succeeded')
    expect(screen.getByTestId('node-step1')).toHaveAttribute('data-resolution', 'cached')
    await userEvent.click(screen.getByTestId('node-step1'))
    expect(screen.getByTestId('config-panel-effective-node')).toHaveAttribute('data-attempt', 'new')
  })

  it('derives paused presentation for every running node', () => {
    render(<DagCanvas
      dagSpec={{ ...dagSpec,
        nodes: [dagSpec.nodes[0], { ...dagSpec.nodes[0], id: 'step2' }],
        edges: [{ from_node: 'step1', from_output: 'result', to_node: 'step2', to_input: 'value' }],
      }}
      runStatus="paused"
      attempts={[attempt('running'), { ...attempt('running'), id: 'second', node_id: 'step2' }]}
    />)
    expect(screen.getByTestId('node-step1')).toHaveAttribute('data-phase', 'paused')
    expect(screen.getByTestId('node-step2')).toHaveAttribute('data-phase', 'paused')
    expect(screen.getByTestId('edge-e-0')).toHaveAttribute('data-active', 'false')
    expect(screen.getByTestId('edge-e-0')).toHaveAttribute('data-dash', '5 5')
    expect(screen.getByTestId('edge-e-0')).toHaveAttribute('data-color', '#2A2A30')
    expect(screen.getByTestId('edge-e-0')).toHaveAttribute('data-marker-color', screen.getByTestId('node-step1').getAttribute('data-color'))
  })

  it('shows paused and held state without a separate approval mode', () => {
    renderCanvas({
      runStatus: 'paused',
      pauseGate: {
        gate_id: 'gate-1',
        gate_name: 'review_pause',
        paused_at: '2026-03-21T00:00:00Z',
      },
      heldNodes: {
        step1: {
          gate_id: 'gate-2',
          gate_name: 'hold_1',
          review_id: 'hold-1', held_at: '2026-03-21T00:00:00Z',
        },
      },
    })

    expect(screen.getByText('Run Paused')).toBeInTheDocument()
    expect(screen.getByText('1 Node Held')).toBeInTheDocument()
    expect(screen.queryByText('Human Only')).not.toBeInTheDocument()
  })

  it('submits a decision for the held node and gate being reviewed', async () => {
    const release = vi.spyOn(api, 'releaseNodes').mockRejectedValueOnce(new Error('Decision declined'))
    try {
      renderCanvas({ heldNodes: { step1: {
        gate_id: 'gate', gate_name: 'Review', review_id: 'hold-1', held_at: '2026-03-21T00:00:00Z',
        input_schema_json: '{"type":"object","properties":{"score":{"const":9007199254740993}}}' ,
      } } })
      fireEvent.click(screen.getByRole('button', { name: 'Release step1' }))
      expect(release).not.toHaveBeenCalled()
      expect(screen.getByText(/9007199254740993/)).toBeInTheDocument()
      const decision = screen.getByRole('textbox', { name: 'Decision' })
      fireEvent.change(decision, { target: { value: '{"score":9007199254740993}' } })
      fireEvent.click(screen.getByRole('button', { name: 'Release' }))
      expect(release).toHaveBeenCalledWith('run-1', { step1: 'hold-1' }, '{"score":9007199254740993}')
      await waitFor(() => expect(screen.getByRole('alert')).toHaveTextContent('Decision declined'))
      expect(decision).toHaveValue('{"score":9007199254740993}')
    } finally {
      release.mockRestore()
    }
  })

  it('discards a decision draft when the node is held by a new firing', () => {
    const hold = { gate_id: 'gate', gate_name: 'Review', review_id: 'hold-1', held_at: 'first', input_schema_json: '{"type":"object"}'  }
    const view = renderCanvas({ heldNodes: { step1: hold } })
    fireEvent.click(screen.getByRole('button', { name: 'Release step1' }))
    fireEvent.change(screen.getByRole('textbox', { name: 'Decision' }), { target: { value: '{"approved":true}' } })
    view.rerender(<DagCanvas dagSpec={dagSpec} attempts={[]} runId="run-1" heldNodes={{ step1: { ...hold, review_id: 'hold-2' } }} />)
    expect(screen.queryByRole('dialog')).toBeNull()
    fireEvent.click(screen.getByRole('button', { name: 'Release step1' }))
    expect(screen.getByRole('textbox', { name: 'Decision' })).toHaveValue('')
  })

  it('releases an untyped hold in one click', async () => {
    const release = vi.spyOn(api, 'releaseNodes').mockRejectedValueOnce(new Error('Run is terminal'))
    try {
      renderCanvas({ heldNodes: { step1: { gate_id: 'gate', gate_name: 'Review', review_id: 'hold-1', held_at: 'now' } } })
      fireEvent.click(screen.getByRole('button', { name: 'Release step1' }))
      expect(release).toHaveBeenCalledWith('run-1', { step1: 'hold-1' })
      expect(screen.queryByRole('dialog')).toBeNull()
      await waitFor(() => expect(screen.getByRole('alert')).toHaveTextContent('Run is terminal'))
    } finally {
      release.mockRestore()
    }
  })

  it.each([
    'pending',
    'pending_placement',
    'context_pending',
    'dispatched',
    'running',
    'killing',
    'succeeded',
    'failed',
    'skipped',
    'killed',
  ])('projects a %s attempt status onto its graph node', (status) => {
    renderCanvas({ attempts: [attempt(status)] })

    expect(screen.getByTestId('node-step1')).toHaveAttribute('data-status', status)
  })

  it('opens the config panel from execution_plan_payload without crashing', async () => {
    const user = userEvent.setup()

    renderCanvas({ runInspect: buildRunInspect() })
    await user.click(screen.getByTestId('node-step1'))

    expect(screen.getByTestId('config-panel-effective-node')).toHaveTextContent('step1')
  })

  it('hydrates runtime child counts and input values when run inspection arrives', async () => {
    const view = renderCanvas()

    expect(screen.getByTestId('node-step1')).toHaveAttribute('data-child-count', '')
    expect(screen.getByTestId('node-__inputs__').getAttribute('data-inputs'))
      .not.toContain('"hasValue":true')

    const inspect = buildRunInspect()
    const executionNode = inspect.execution_plan_payload!.execution.step1
    inspect.execution_plan_payload!.input_values = {
      count: { kind: 'json', value: { kind: 'integer', decimal: '26' } },
    }
    inspect.runtime_child_projections = {
      step1: {
        graph: { nodes: [], edges: [] },
        children: [1, 2].map((ordinal) => ({
          attempt_id: `child-attempt-${ordinal}`,
          recovery: { system_retry_count: 0, block_retry_count: 0, retry_count: 0, history_complete: true, retries: [] },
          node_id: `child-${ordinal}`,
          role: 'leaf' as const,
          status: 'succeeded',
          label: `Child ${ordinal}`,
          execution_node: executionNode,
        })),
      },
    }
    view.rerender(
      <DagCanvas
        dagSpec={dagSpec}
        runInspect={inspect}
        attempts={[]}
        runId="run-1"
        runStatus="running"
      />,
    )

    expect(await screen.findByTestId('node-step1')).toHaveAttribute('data-child-count', '2')
    expect(screen.getByTestId('node-__inputs__').getAttribute('data-inputs'))
      .toContain('"hasValue":true')
  })
})
