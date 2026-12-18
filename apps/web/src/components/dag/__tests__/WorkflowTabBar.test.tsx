import { fireEvent, render, screen } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { describe, expect, it, vi } from 'vitest'

import WorkflowTabBar from '../WorkflowTabBar'
import type { SurfaceDiscoveredWorkflow } from '@athena/contracts/generated/shared-contracts'

vi.mock('@/context/AgentAttachmentContext', () => ({
  useAgentAttachmentsOptional: () => null,
}))

vi.mock('@/hooks/useShiftKey', () => ({
  useShiftKey: () => false,
}))

const SOURCE_ID = 'attachment:11111111-1111-4111-8111-111111111111'

function workflow(
  workflowKey: string,
  name: string,
  nodeCount: number,
): SurfaceDiscoveredWorkflow {
  return {
    workflow_key: workflowKey,
    name,
    file_path: `${name}.py`,
    graph: {
      nodes: Array.from({ length: nodeCount }, (_, index) => ({ id: `node-${index}` })),
      edges: [],
    },
    source_id: SOURCE_ID,
  }
}

function workflowId(workflowKey: string): string {
  return `${SOURCE_ID}\u0000${workflowKey}`
}

describe('WorkflowTabBar', () => {
  it('only occupies canvas space while workflows exist', () => {
    const { container, rerender } = render(
      <WorkflowTabBar
        workflows={[]}
        activeWorkflowId={null}
        onSelectWorkflow={vi.fn()}
      />,
    )

    expect(container).toBeEmptyDOMElement()

    rerender(
      <WorkflowTabBar
        workflows={[workflow('wf:1', 'Workflow A', 3)]}
        activeWorkflowId={workflowId('wf:1')}
        onSelectWorkflow={vi.fn()}
      />,
    )
    expect(screen.getByRole('button', { name: 'Workflow A' })).toBeInTheDocument()

    rerender(
      <WorkflowTabBar
        workflows={[]}
        activeWorkflowId={null}
        onSelectWorkflow={vi.fn()}
      />,
    )

    expect(container).toBeEmptyDOMElement()
  })

  it('selects workflows by workflow key', async () => {
    const user = userEvent.setup()
    const onSelectWorkflow = vi.fn()

    render(
      <WorkflowTabBar
        workflows={[
          workflow('workflows/train.py:run', 'Workflow A', 3),
        ]}
        activeWorkflowId={workflowId('workflows/train.py:run')}
        onSelectWorkflow={onSelectWorkflow}
      />,
    )

    await user.click(screen.getByRole('button', { name: 'Workflow A' }))
    expect(onSelectWorkflow).toHaveBeenCalledWith(workflowId('workflows/train.py:run'))
  })

  it('scrolls the workflow strip horizontally on mouse wheel', () => {
    render(
      <WorkflowTabBar
        workflows={[
          workflow('wf:1', 'Workflow A', 3),
          workflow('wf:2', 'Workflow B', 2),
        ]}
        activeWorkflowId={workflowId('wf:1')}
        onSelectWorkflow={vi.fn()}
      />,
    )

    const scrollContainer = screen.getByTestId('workflow-tab-scroll')
    Object.defineProperty(scrollContainer, 'scrollWidth', {
      configurable: true,
      value: 500,
    })
    Object.defineProperty(scrollContainer, 'clientWidth', {
      configurable: true,
      value: 200,
    })

    expect(scrollContainer.scrollLeft).toBe(0)
    fireEvent.wheel(scrollContainer, { deltaY: 48 })
    expect(scrollContainer.scrollLeft).toBe(48)
  })

  it('uses one stable run accent outside the preparation dialog', () => {
    render(
      <WorkflowTabBar
        workflows={[
          workflow('wf:1', 'Workflow A', 3),
        ]}
        activeWorkflowId={workflowId('wf:1')}
        onSelectWorkflow={vi.fn()}
        onRunPipeline={vi.fn()}
        canRun
      />,
    )

    const buttons = screen.getAllByRole('button')
    const runButton = buttons[buttons.length - 1]
    expect(runButton).toHaveClass('bg-athena-500/20')
    expect(runButton.querySelector('span.absolute')).toBeNull()
  })
})
