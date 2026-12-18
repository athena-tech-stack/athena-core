import { fireEvent, render, screen } from '@testing-library/react'
import { describe, expect, it, vi } from 'vitest'
import { WorkflowDrillOverlay } from '../WorkflowDrillOverlay'

const mocks = vi.hoisted(() => ({
  panelProps: null as Record<string, unknown> | null,
}))

vi.mock('../NestedWorkflowCanvas', () => ({
  default: ({ page, onSelectNode }: {
    page: { label: string }
    onSelectNode: (selection: unknown) => void
  }) => (
    <button
      type="button"
      onClick={() => onSelectNode({
        node: { block_key: "workflow.py:child", id: 'child', label: 'Child', entrypoint: 'child', file_path: 'workflow.py' },
        executionPlanNode: null,
        runAttemptId: 'attempt-1',
        dagEdges: [],
        position: { x: 10, y: 20 },
        runtimeChildCount: 2,
        runtimeNodeStatus: 'running',
      })}
    >
      Canvas {page.label}
    </button>
  ),
}))

vi.mock('@/components/panels/ConfigPanel', () => ({
  default: (props: Record<string, unknown>) => {
    mocks.panelProps = props
    return (
      <section aria-label="Node details">
        <button type="button" onClick={() => (props.onClose as () => void)()}>Close node</button>
        <button
          type="button"
          onClick={() => (props.onDrillInto as (page: unknown) => void)({
            kind: 'runtime',
            parentNodeId: 'child',
            label: 'Child',
          })}
        >
          Drill child
        </button>
      </section>
    )
  },
}))

const staticPage = (label: string) => ({
  kind: 'static' as const,
  label,
  graph: { nodes: [], edges: [] },
})

describe('WorkflowDrillOverlay', () => {
  it('stays absent without a drill stack', () => {
    const { container } = render(
      <WorkflowDrillOverlay stack={[]} onBack={vi.fn()} onDrill={vi.fn()} />,
    )
    expect(container).toBeEmptyDOMElement()
  })

  it('renders the active page, breadcrumb, and explicit back action', () => {
    const onBack = vi.fn()
    render(
      <WorkflowDrillOverlay
        stack={[staticPage('Parent'), staticPage('Nested')]}
        onBack={onBack}
        onDrill={vi.fn()}
      />,
    )

    expect(screen.getByRole('button', { name: 'Canvas Nested' })).toBeInTheDocument()
    expect(screen.getByText('Parent › Nested')).toBeInTheDocument()
    fireEvent.click(screen.getByRole('button', { name: 'Back' }))
    expect(onBack).toHaveBeenCalledOnce()
  })

  it('opens node details, forwards run context, and closes the panel before the page', () => {
    const onBack = vi.fn()
    const onDrill = vi.fn()
    const onOpenArtifact = vi.fn()
    const onOpenSessionSurface = vi.fn()
    const onOpenAgentSurface = vi.fn()
    render(
      <WorkflowDrillOverlay
        stack={[staticPage('Parent')]}
        onBack={onBack}
        onDrill={onDrill}
        runId="run-1"
        runSourceBranch="main"
        runIsTerminal
        onOpenArtifact={onOpenArtifact}
        runSessionTargetId="session-2"
        onOpenSessionSurface={onOpenSessionSurface}
        onOpenAgentSurface={onOpenAgentSurface}
      />,
    )

    fireEvent.click(screen.getByRole('button', { name: 'Canvas Parent' }))
    expect(screen.getByRole('region', { name: 'Node details' })).toBeInTheDocument()
    expect(mocks.panelProps).toMatchObject({
      runId: 'run-1',
      runAttemptId: 'attempt-1',
      runSourceBranch: 'main',
      runIsTerminal: true,
      runSessionTargetId: 'session-2',
      onOpenSessionSurface,
      onOpenAgentSurface,
      runtimeChildCount: 2,
      runtimeNodeStatus: 'running',
    })

    fireEvent.click(screen.getByRole('button', { name: 'Drill child' }))
    expect(onDrill).toHaveBeenCalledWith({
      kind: 'runtime',
      parentNodeId: 'child',
      label: 'Child',
    })

    fireEvent.keyDown(window, { key: 'Escape' })
    expect(screen.queryByRole('region', { name: 'Node details' })).not.toBeInTheDocument()
    expect(onBack).not.toHaveBeenCalled()

    fireEvent.keyDown(window, { key: 'Escape' })
    expect(onBack).toHaveBeenCalledOnce()
  })

  it('leaves Escape to a maximized panel and resets selection when depth changes', () => {
    const onBack = vi.fn()
    const { rerender } = render(
      <WorkflowDrillOverlay
        stack={[staticPage('Parent')]}
        onBack={onBack}
        onDrill={vi.fn()}
      />,
    )
    fireEvent.click(screen.getByRole('button', { name: 'Canvas Parent' }))

    const maximized = document.createElement('div')
    maximized.dataset.configPanelMaximized = 'true'
    document.body.appendChild(maximized)
    fireEvent.keyDown(window, { key: 'Escape' })
    expect(screen.getByRole('region', { name: 'Node details' })).toBeInTheDocument()
    expect(onBack).not.toHaveBeenCalled()
    maximized.remove()

    rerender(
      <WorkflowDrillOverlay
        stack={[staticPage('Parent'), staticPage('Nested')]}
        onBack={onBack}
        onDrill={vi.fn()}
      />,
    )
    expect(screen.queryByRole('region', { name: 'Node details' })).not.toBeInTheDocument()
  })
})
