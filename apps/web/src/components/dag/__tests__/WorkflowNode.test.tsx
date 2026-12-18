import { render, screen } from '@testing-library/react'
import { describe, expect, it, vi } from 'vitest'

import WorkflowNode from '../WorkflowNode'
import { deriveNodePresentation } from '../nodePresentation'

vi.mock('@xyflow/react', () => ({
  Handle: () => <div data-testid="handle" />,
  Position: {
    Top: 'top',
    Bottom: 'bottom',
  },
}))

vi.mock('@/hooks/useShiftKey', () => ({
  useShiftKey: () => false,
}))

describe('WorkflowNode', () => {
  it('shows only the combined execution retry count', () => {
    const props = {
      data: {
        label: 'Training',
        filePath: 'train.py',
        execution: deriveNodePresentation({ status: 'running' }),
        recovery: {
          system_retry_count: 2,
          block_retry_count: 1, retry_count: 3,
          history_complete: false,
          retries: [{
            number: 2,
            category: 'system',
            at: '2026-10-13T16:28:00Z',
            reason: 'Execution resource lost',
            backend: 'process',
            details: null,
          }],
        },
      },
    } as unknown as React.ComponentProps<typeof WorkflowNode>
    render(<WorkflowNode {...props} />)
    const retry = screen.getByText('3 retries')
    expect(retry).not.toHaveAttribute('title')
  })

  it.each([
    ['succeeded', 'complete'],
    ['failed', 'partial'],
    ['killed', 'partial'],
  ])('renders retained progress as %s without activity animation', (status, mode) => {
    const heldInfo = { gate_id: 'gate', gate_name: 'review', review_id: 'hold-1', held_at: '2026-09-11T00:00:00Z' }
    const props = {
      data: {
        label: 'Finished node',
        filePath: 'blocks/finished.py',
        execution: deriveNodePresentation({ status, heldInfo, progress: { current: 5, total: 5 } }),
        heldInfo,
      },
    } as unknown as React.ComponentProps<typeof WorkflowNode>
    const { container } = render(<WorkflowNode {...props} />)
    expect(screen.getByRole('progressbar', { name: `${mode} progress` })).toHaveAttribute('aria-valuenow', '100')
    expect(screen.getByText('5/5')).toBeInTheDocument()
    expect(screen.queryByTitle(/Held by gate/)).not.toBeInTheDocument()
    expect(container.querySelector('.animate-indeterminate, .animate-pulse, .transition-all.duration-300')).not.toBeInTheDocument()
  })

  it('keeps child completion progress static too', () => {
    const props = {
      data: {
        label: 'Map',
        filePath: '',
        role: 'expander',
        visualKind: 'map',
        childCount: 3,
        execution: deriveNodePresentation({ status: 'succeeded', childProgress: { done: 3, total: 3 } }),
      },
    } as unknown as React.ComponentProps<typeof WorkflowNode>
    render(<WorkflowNode {...props} />)
    expect(screen.getByRole('progressbar', { name: 'complete progress' })).toHaveAttribute('aria-valuenow', '100')
  })

  it('renders pending placement nodes as waiting work', () => {
    const props = {
      id: 'queued_node',
      selected: false,
      dragging: false,
      zIndex: 0,
      isConnectable: false,
      type: 'workflow',
      data: {
        label: 'QueuedNode',
        filePath: 'blocks/queued.py',
        execution: deriveNodePresentation({ status: 'pending_placement' }),
        config: {},
      },
    } as unknown as React.ComponentProps<typeof WorkflowNode>

    const { container } = render(
      <WorkflowNode {...props} />,
    )

    expect(container.querySelector('.bg-blue-400')).toBeInTheDocument()
    expect(container.querySelector('.animate-pulse')).toBeInTheDocument()
  })

  it('renders dep_failed nodes plainly on the canvas', () => {
    const props = {
      id: 'compute_statistics',
      selected: false,
      dragging: false,
      zIndex: 0,
      isConnectable: false,
      type: 'workflow',
      data: {
        label: 'ComputeStatistics',
        filePath: 'blocks/compute.py',
        execution: deriveNodePresentation({ status: 'skipped', resolution: 'dep_failed' }),
        config: {},
      },
    } as unknown as React.ComponentProps<typeof WorkflowNode>

    render(
      <WorkflowNode {...props} />,
    )

    expect(screen.queryByTitle('Blocked by upstream failure')).not.toBeInTheDocument()
    expect(screen.queryByLabelText('Dep Failed')).not.toBeInTheDocument()
  })

  it('shows materialized runtime children on an adaptive leaf', () => {
    const props = {
      id: 'adaptive_node',
      selected: false,
      dragging: false,
      zIndex: 0,
      isConnectable: false,
      type: 'workflow',
      data: {
        label: 'AdaptiveNode',
        filePath: 'blocks/adaptive.py',
        execution: deriveNodePresentation({ status: 'running' }),
        role: 'leaf',
        childCount: 3,
      },
    } as unknown as React.ComponentProps<typeof WorkflowNode>

    render(<WorkflowNode {...props} />)

    expect(screen.getByLabelText('3 materialized child nodes')).toHaveTextContent('3')
  })

  it('renders missing discovery nodes as non-interactive warnings', () => {
    const props = {
      id: 'missing_node',
      selected: false,
      dragging: false,
      zIndex: 0,
      isConnectable: false,
      type: 'workflow',
      data: {
        label: 'MissingNode',
        filePath: 'blocks/missing.py',
        execution: deriveNodePresentation({ status: 'pending' }),
        config: {},
        discoveryState: 'missing',
        discoveryMessage: 'Missing from active discovery.',
      },
    } as unknown as React.ComponentProps<typeof WorkflowNode>

    const { container } = render(
      <WorkflowNode {...props} />,
    )

    expect(container.firstChild).toHaveAttribute('title', 'Missing from active discovery.')
    expect(container.firstChild).toHaveClass('border-dashed')
    expect(container.firstChild).toHaveClass('opacity-60')
    expect(container.firstChild).toHaveClass('cursor-default')
    expect(screen.getAllByTitle('Missing from active discovery.')).toHaveLength(2)
  })

  it('renders source-unavailable nodes with warning copy but without orphan styling', () => {
    const props = {
      id: 'offline_node',
      selected: false,
      dragging: false,
      zIndex: 0,
      isConnectable: false,
      type: 'workflow',
      data: {
        label: 'OfflineNode',
        filePath: 'blocks/offline.py',
        execution: deriveNodePresentation({ status: 'pending' }),
        config: {},
        discoveryState: 'source_unavailable',
        discoveryMessage: 'Workspace repo "repo" is disconnected.',
      },
    } as unknown as React.ComponentProps<typeof WorkflowNode>

    const { container } = render(
      <WorkflowNode {...props} />,
    )

    expect(container.firstChild).toHaveAttribute('title', 'Workspace repo "repo" is disconnected.')
    expect(container.firstChild).not.toHaveClass('border-dashed')
    expect(container.firstChild).toHaveClass('border-line')
    expect(container.firstChild).not.toHaveClass('opacity-60')
    expect(container.firstChild).not.toHaveClass('cursor-default')
  })
})
