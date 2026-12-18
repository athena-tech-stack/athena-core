import type { ReactNode } from 'react'
import { fireEvent, render, screen } from '@testing-library/react'
import { describe, expect, it, vi } from 'vitest'

import NestedWorkflowCanvas from '../NestedWorkflowCanvas'
import WorkflowNode from '../WorkflowNode'
import { WorkflowDrillOverlay } from '../WorkflowDrillOverlay'
import type { NodeExecutionPresentation } from '../nodePresentation'
import type { RunExecutionPlanNode, RunRuntimeChildProjection, RunStatus } from '@/types'

function executionNode(
  label: string,
  entrypoint: string,
  filePath: string,
  config: Record<string, unknown> = {},
): RunExecutionPlanNode {
  return {
    role: 'leaf',
    config_ref: null,
    label,
    entrypoint: entrypoint,
    file_path: filePath,
    block_key: `${filePath}:${entrypoint}`,
    code_ref: { repo_url: 'https://github.com/example/repo', commit_sha: 'a'.repeat(40) },
    environment: null,
    config,
    secrets: [],
    policy: {},
  }
}

vi.mock('@xyflow/react', () => ({
  ReactFlow: ({
    nodes = [],
    edges = [],
    children,
    onNodeClick,
  }: {
    nodes?: Array<{
      id: string
      data: Record<string, unknown>
      position: { x: number; y: number }
    }>
    edges?: Array<{ source: string; target: string }>
    children?: ReactNode
    onNodeClick?: (
      event: React.MouseEvent,
      node: { id: string; data: Record<string, unknown> },
    ) => void
  }) => (
    <div data-testid="react-flow">
      {nodes.map((node) => (
        <div
          key={node.id}
          data-testid={`node-${node.id}`}
          data-status={String((node.data.execution as NodeExecutionPresentation)?.status ?? '')}
          data-phase={(node.data.execution as NodeExecutionPresentation)?.phase}
          data-recovery={JSON.stringify(node.data.recovery)}
          data-x={node.position.x}
          data-y={node.position.y}
          onClick={(event) => onNodeClick?.(event, node)}
        >
          {node.id === '__inputs__' ? null : (
            <WorkflowNode {...{ id: node.id, data: node.data } as React.ComponentProps<typeof WorkflowNode>} />
          )}
        </div>
      ))}
      {edges.map((edge) => (
        <div
          key={`${edge.source}-${edge.target}`}
          data-testid={`edge-${edge.source}-${edge.target}`}
        />
      ))}
      {children}
    </div>
  ),
  Background: () => null,
  Controls: () => null,
  Panel: ({ children }: { children: ReactNode }) => <>{children}</>,
  MarkerType: { ArrowClosed: 'arrow-closed' },
  Handle: () => null,
  Position: { Top: 'top', Bottom: 'bottom' },
}))

describe('NestedWorkflowCanvas runtime projections', () => {
  it('shows and releases nested holds, follows run pause changes, and preserves terminal states', () => {
    const nodeId = 'sweep[3]/inner/train'
    const heldInfo = { gate_id: 'review', gate_name: 'Review training', review_id: 'hold-1', held_at: '2026-11-18T00:00:00Z' }
    const onReleaseNode = vi.fn()
    const runtimeProjection = (status: string): RunRuntimeChildProjection => ({
      graph: {
        nodes: [{ id: nodeId, label: 'Train', role: 'leaf', kind: 'call', block_key: 'train.py:train' }],
        edges: [],
      },
      children: [{
        attempt_id: 'attempt-train',
        node_id: nodeId,
        role: 'leaf',
        status,
        label: 'Train',
        recovery: { system_retry_count: 0, block_retry_count: 0, retry_count: 0, history_complete: true, retries: [] },
        execution_node: executionNode('Train', 'train', 'train.py'),
      }],
    })
    const overlay = (status: string, runStatus: RunStatus, held: boolean) => (
      <WorkflowDrillOverlay
        stack={[{ kind: 'runtime', parentNodeId: 'sweep[3]/inner', label: 'Inner' }]}
        runtimeChildProjections={{ 'sweep[3]/inner': runtimeProjection(status) }}
        runStatus={runStatus}
        heldNodes={held ? { [nodeId]: heldInfo } : {}}
        onReleaseNode={onReleaseNode}
        onBack={vi.fn()}
        onDrill={vi.fn()}
      />
    )
    const view = render(overlay('running', 'running', true))

    expect(screen.getByTestId(`node-${nodeId}`)).toHaveAttribute('data-phase', 'held')
    fireEvent.click(screen.getByRole('button', { name: 'Held by gate: Review training — click to release' }))
    expect(onReleaseNode).toHaveBeenCalledExactlyOnceWith(nodeId)

    view.rerender(overlay('running', 'paused', false))
    expect(screen.queryByTitle(/Held by gate/)).not.toBeInTheDocument()
    expect(screen.getByTestId(`node-${nodeId}`)).toHaveAttribute('data-phase', 'paused')
    expect(screen.queryByRole('progressbar')).not.toBeInTheDocument()

    view.rerender(overlay('running', 'running', false))
    expect(screen.getByTestId(`node-${nodeId}`)).toHaveAttribute('data-phase', 'running')
    expect(screen.getByRole('progressbar', { name: 'active progress' })).toBeInTheDocument()

    view.rerender(overlay('succeeded', 'paused', true))
    expect(screen.getByTestId(`node-${nodeId}`)).toHaveAttribute('data-phase', 'succeeded')
    expect(screen.queryByTitle(/Held by gate/)).not.toBeInTheDocument()

    view.rerender(
      <NestedWorkflowCanvas
        page={{ kind: 'static', label: 'Authored body', graph: runtimeProjection('running').graph }}
        runStatus="paused"
        heldNodes={{ [nodeId]: heldInfo }}
        onReleaseNode={onReleaseNode}
        onSelectNode={vi.fn()}
      />,
    )
    expect(screen.getByTestId(`node-${nodeId}`)).toHaveAttribute('data-phase', 'pending')
    expect(screen.queryByTitle(/Held by gate/)).not.toBeInTheDocument()
  })

  it('renders server-projected status and edges and opens the exact runtime node', () => {
    const onSelectNode = vi.fn()
    const runtimeProjection: RunRuntimeChildProjection = {
      graph: {
        scope_inputs: ['item'],
        nodes: [
          { block_key: "blocks/sample.py:sample",
            id: 'adaptive.sample',
            label: 'Sample',
            file_path: 'blocks/sample.py',
            entrypoint: 'sample',
            role: 'leaf',
            kind: 'call',
          },
          { block_key: "blocks/score.py:score",
            id: 'adaptive.score',
            label: 'Score',
            file_path: 'blocks/score.py',
            entrypoint: 'score',
            role: 'leaf',
            kind: 'call',
            child_count: 3,
          },
        ],
        edges: [
          {
            from_node: 'adaptive.sample',
            from_output: 'result',
            to_node: 'adaptive.score',
            to_input: 'sample',
          },
        ],
      },
      children: [
        {
          attempt_id: 'attempt-sample',
          recovery: { system_retry_count: 1, block_retry_count: 0, retry_count: 1, history_complete: false, retries: [] },
          node_id: 'adaptive.sample',
          role: 'leaf',
          status: 'succeeded',
          label: 'Sample',
          execution_node: executionNode('Sample', 'sample', 'blocks/sample.py'),
        },
        {
          attempt_id: 'attempt-score',
          recovery: { system_retry_count: 0, block_retry_count: 0, retry_count: 0, history_complete: true, retries: [] },
          node_id: 'adaptive.score',
          role: 'leaf',
          status: 'running',
          label: 'Score',
          execution_node: executionNode(
            'Score',
            'score',
            'blocks/score.py',
            { threshold: 0.8 },
          ),
        },
      ],
    }

    render(
      <NestedWorkflowCanvas
        page={{ kind: 'runtime', parentNodeId: 'adaptive', label: 'Adaptive' }}
        runtimeChildProjections={{ adaptive: runtimeProjection }}
        onSelectNode={onSelectNode}
      />,
    )

    expect(screen.getByTestId('node-adaptive.sample')).toHaveAttribute('data-recovery', JSON.stringify(runtimeProjection.children[0].recovery))
    expect(screen.getByTestId('node-adaptive.sample')).toHaveAttribute(
      'data-status',
      'succeeded',
    )
    expect(screen.getByTestId('node-adaptive.score')).toHaveAttribute(
      'data-status',
      'running',
    )
    expect(screen.getByTestId('node-adaptive.score')).toHaveAttribute('data-phase', 'running')
    expect(
      screen.getByTestId('edge-adaptive.sample-adaptive.score'),
    ).toBeInTheDocument()

    fireEvent.click(screen.getByTestId('node-adaptive.score'), {
      clientX: 12,
      clientY: 34,
    })
    expect(onSelectNode).toHaveBeenCalledTimes(1)
    expect(onSelectNode.mock.calls[0][0]).toMatchObject({
      node: { block_key: "blocks/score.py:score",
        id: 'adaptive.score',
        entrypoint: 'score',
        file_path: 'blocks/score.py',
      },
      executionPlanNode: {
        config: { threshold: 0.8 },
      },
      runAttemptId: 'attempt-score',
      runtimeChildCount: 3,
      runtimeNodeStatus: 'running',
    })
    expect(onSelectNode.mock.calls[0][0].dagEdges).toEqual(
      runtimeProjection.graph.edges,
    )
  })

  it('stacks an edge-less runtime fan-out vertically without inventing dependencies', () => {
    const runtimeProjection: RunRuntimeChildProjection = {
      graph: {
        nodes: ['first', 'second', 'third'].map((id) => ({ block_key: "workflows.py:construct_packing",
          id,
          label: id,
          file_path: 'workflows.py',
          entrypoint: 'construct_packing',
          role: 'leaf' as const,
          kind: 'call' as const,
        })),
        edges: [],
      },
      children: ['first', 'second', 'third'].map((id) => ({
        attempt_id: `attempt-${id}`,
        recovery: { system_retry_count: 0, block_retry_count: 0, retry_count: 0, history_complete: true, retries: [] },
        node_id: id,
        role: 'leaf' as const,
        status: 'pending',
        label: id,
        execution_node: executionNode(id, 'construct_packing', 'workflows.py'),
      })),
    }

    render(
      <NestedWorkflowCanvas
        page={{ kind: 'runtime', parentNodeId: 'adaptive', label: 'Adaptive' }}
        runtimeChildProjections={{ adaptive: runtimeProjection }}
        onSelectNode={vi.fn()}
      />,
    )

    const nodes = ['first', 'second', 'third'].map((id) => screen.getByTestId(`node-${id}`))
    const xPositions = nodes.map((node) => Number(node.getAttribute('data-x')))
    const yPositions = nodes.map((node) => Number(node.getAttribute('data-y')))

    expect(new Set(xPositions).size).toBe(1)
    expect(yPositions[0]).toBeLessThan(yPositions[1])
    expect(yPositions[1]).toBeLessThan(yPositions[2])
    expect(screen.queryAllByTestId(/^edge-/)).toHaveLength(0)
  })
})
