import type { ReactNode } from 'react'
import { fireEvent, render, screen } from '@testing-library/react'
import { describe, expect, it, beforeEach, vi } from 'vitest'

import EditableDagCanvas from '../EditableDagCanvas'
import { deriveNodePresentation } from '../nodePresentation'
import type { DagSpec, DiscoverySource, SurfaceDiscoveredBlock, WorkflowGraphProjection } from '@athena/contracts/generated/shared-contracts'

const {
  addAttachmentSpy,
  removeAttachmentSpy,
  isAttachedSpy,
  setNodesStateSpy,
  setEdgesStateSpy,
} = vi.hoisted(() => ({
  addAttachmentSpy: vi.fn(),
  removeAttachmentSpy: vi.fn(),
  isAttachedSpy: vi.fn(() => false),
  setNodesStateSpy: vi.fn(),
  setEdgesStateSpy: vi.fn(),
}))

vi.mock('@xyflow/react', () => ({
  ReactFlow: ({
    nodes = [],
    edges = [],
    onNodeClick,
    nodesConnectable,
    children,
  }: {
    nodes?: Array<{
      id: string
      data: Record<string, unknown>
    }>
    edges?: Array<{
      id: string
      markerEnd?: { type?: string; color?: string } | undefined
    }>
    onNodeClick?: (event: unknown, node: unknown) => void
    nodesConnectable?: boolean
    children?: ReactNode
  }) => (
    <div data-testid="react-flow" data-connectable={String(nodesConnectable)}>
      {nodes.map((node) => (
        <button
          key={node.id}
          type="button"
          data-testid={`node-${node.id}`}
          data-discovery-state={String(node.data.discoveryState ?? 'none')}
          data-discovery-message={String(node.data.discoveryMessage ?? '')}
          onClick={(event) => onNodeClick?.(event, node)}
        >
          {node.id}
        </button>
      ))}
      {edges.map((edge) => (
        <div
          key={edge.id}
          data-testid={`edge-${edge.id}`}
          data-marker-type={edge.markerEnd?.type ?? 'none'}
          data-marker-color={edge.markerEnd?.color ?? 'none'}
        />
      ))}
      {children}
    </div>
  ),
  Background: () => <div data-testid="react-flow-background" />,
  Controls: () => <div data-testid="react-flow-controls" />,
  MiniMap: () => <div data-testid="react-flow-minimap" />,
  Panel: ({ children }: { children?: ReactNode }) => <div>{children}</div>,
  useNodesState: (initial: unknown[]) => [initial, setNodesStateSpy, vi.fn()],
  useEdgesState: (initial: unknown[]) => [initial, setEdgesStateSpy, vi.fn()],
  MarkerType: { ArrowClosed: 'arrow-closed' },
  addEdge: (edge: unknown, eds: unknown[]) => [...eds, edge],
}))

vi.mock('@/components/panels/ConfigPanel', () => ({
  default: ({ node, sourceId }: { node: { id: string }; sourceId?: string | null }) => (
    <div data-testid="config-panel">{node.id}:{sourceId ?? 'none'}</div>
  ),
}))

vi.mock('@/context/AgentAttachmentContext', () => ({
  useAgentAttachmentsOptional: () => ({
    canAttach: true,
    addAttachment: addAttachmentSpy,
    removeAttachment: removeAttachmentSpy,
    isAttached: isAttachedSpy,
  }),
}))

const dagSpec: DagSpec = {
  nodes: [
    { block_key: "blocks/train.py:train",
      id: 'active-node',
      entrypoint: 'train',
      file_path: 'blocks/train.py',
      label: 'Train',
      code_ref: {
        repo_url: 'https://github.com/test/active.git',
      },
    },
    { block_key: "blocks/evaluate.py:evaluate",
      id: 'missing-node',
      entrypoint: 'evaluate',
      file_path: 'blocks/evaluate.py',
      label: 'Evaluate',
      code_ref: {
        repo_url: 'https://github.com/test/active.git',
      },
    },
    { block_key: "blocks/offline.py:offline",
      id: 'offline-node',
      entrypoint: 'offline',
      file_path: 'blocks/offline.py',
      label: 'Offline',
      code_ref: {
        repo_url: 'https://github.com/test/offline.git',
      },
    },
  ],
  edges: [
    {
      from_node: 'active-node',
      from_output: 'result',
      to_node: 'missing-node',
      to_input: 'payload',
    },
  ],
}

const activeBlocks: SurfaceDiscoveredBlock[] = [
  { block_key: "blocks/train.py:train",
    entrypoint: 'train',
    name: 'train',
    file_path: 'blocks/train.py',
    inputs: [],
    outputs: [],
    config: null,
    description: null,
    language: 'python',
    source_id: 'attachment:attachment-active',
    source_kind: 'attachment',
    workspace_id: '77777777-7777-7777-7777-777777777777',
    attachment_id: 'attachment-active',
    repo_url: 'https://github.com/test/active.git',
  },
]

const sources: DiscoverySource[] = [
  {
    source_id: 'attachment:attachment-active',
    source_kind: 'attachment',
    workspace_id: '77777777-7777-7777-7777-777777777777',
    workspace_name: 'Active Repo',
    repo_url: 'https://github.com/test/active.git',
    attachment_id: 'attachment-active',
    branch_name: 'main',
    commit_sha: 'active-repo-sha-1',
    is_dirty: false,
    availability: 'ready',
    availability_label: 'ready',
    availability_tone: 'active',
    is_active: true,
    can_edit_config: true,
    sdk_versions: { python: '0.1.0' },
  },
  {
    source_id: 'attachment:attachment-offline',
    source_kind: 'attachment',
    workspace_id: '88888888-8888-8888-8888-888888888888',
    workspace_name: 'Offline Repo',
    repo_url: 'https://github.com/test/offline.git',
    attachment_id: 'attachment-offline',
    branch_name: 'main',
    commit_sha: 'offline-repo-sha-1',
    is_dirty: false,
    availability: 'disconnected',
    availability_label: 'disconnected',
    availability_tone: 'muted',
    is_active: false,
    can_edit_config: false,
    sdk_versions: {},
  },
]

function renderCanvas({
  dagSpecOverride,
  blocks = activeBlocks,
  discoverySources = sources,
  isDiscoveryLoading = false,
  workflowSourceId = null,
  workflowKey = 'workflows/main.py:main',
  inputsNodeInputs = [],
  outputsNodeOutputs = [],
  onRunPipeline,
  onOpenRegistry,
  registryCounts,
}: {
  dagSpecOverride?: WorkflowGraphProjection
  blocks?: SurfaceDiscoveredBlock[]
  discoverySources?: DiscoverySource[]
  isDiscoveryLoading?: boolean
  workflowSourceId?: string | null
  workflowKey?: string | null
  inputsNodeInputs?: Array<{ name: string; type?: string | null }>
  outputsNodeOutputs?: string[]
  onRunPipeline?: () => void
  onOpenRegistry?: (tab: 'workflows' | 'blocks' | 'inspectors') => void
  registryCounts?: {
    workflows: number
    blocks: number
    inspectors: number
  }
} = {}) {
  return render(
    <EditableDagCanvas
      dagSpec={dagSpecOverride ?? dagSpec}
      onOpenRegistry={onOpenRegistry}
      registryCounts={registryCounts}
      blocks={blocks}
      sources={discoverySources}
      workflowSourceId={workflowSourceId}
      workflowKey={workflowKey}
      isDiscoveryLoading={isDiscoveryLoading}
      inputsNodeInputs={inputsNodeInputs}
      outputsNodeOutputs={outputsNodeOutputs}
      onRunPipeline={onRunPipeline}
    />,
  )
}

describe('EditableDagCanvas discovery reconciliation', () => {
  it('does not offer canvas edge authoring', () => {
    renderCanvas()
    expect(screen.getByTestId('react-flow')).toHaveAttribute('data-connectable', 'false')
  })

  beforeEach(() => {
    addAttachmentSpy.mockReset()
    removeAttachmentSpy.mockReset()
    isAttachedSpy.mockReset()
    isAttachedSpy.mockReturnValue(false)
    setNodesStateSpy.mockReset()
    setEdgesStateSpy.mockReset()
  })

  it('classifies nodes against active discovery and unavailable sources', () => {
    renderCanvas()

    expect(screen.getByTestId('node-active-node')).toHaveAttribute('data-discovery-state', 'active')
    expect(screen.getByTestId('node-missing-node')).toHaveAttribute('data-discovery-state', 'missing')
    expect(screen.getByTestId('node-offline-node')).toHaveAttribute('data-discovery-state', 'source_unavailable')
    expect(screen.getByTestId('node-offline-node')).toHaveAttribute(
      'data-discovery-message',
      expect.stringContaining('disconnected'),
    )
    expect(screen.getByText('1 unresolved')).toBeInTheDocument()
    expect(screen.getByText('1 repo unavailable')).toBeInTheDocument()
  })

  it('suppresses reconciliation warnings while discovery is still loading', () => {
    renderCanvas({
      blocks: [],
      discoverySources: [],
      isDiscoveryLoading: true,
    })

    expect(screen.getByTestId('node-active-node')).toHaveAttribute('data-discovery-state', 'none')
    expect(screen.getByTestId('node-missing-node')).toHaveAttribute('data-discovery-state', 'none')
    expect(screen.queryByText(/unresolved/i)).not.toBeInTheDocument()
    expect(screen.queryByText(/repo unavailable/i)).not.toBeInTheDocument()
  })

  it('opens an external block from its selected branch without marking it unresolved', () => {
    const externalSource = { ...sources[1], availability: 'ready', is_active: true }
    renderCanvas({
      workflowSourceId: sources[0].source_id,
      dagSpecOverride: {
        nodes: [{ block_key: "src/shared_blocks/blocks/posterior_inference.py:infer_posterior_wells",
          id: 'infer_posterior_wells',
          entrypoint: 'infer_posterior_wells',
          file_path: 'src/shared_blocks/blocks/posterior_inference.py',
          code_ref: null,
          authored_code_selector: {
            repo_url: externalSource.repo_url!,
            branch_name: externalSource.branch_name!,
          },
        }],
      },
      blocks: [{ block_key: "src/shared_blocks/blocks/posterior_inference.py:infer_posterior_wells",
        name: 'infer_posterior_wells',
        entrypoint: 'infer_posterior_wells',
        file_path: 'src/shared_blocks/blocks/posterior_inference.py',
        source_id: externalSource.source_id,
      }],
      discoverySources: [sources[0], externalSource],
    })

    const node = screen.getByTestId('node-infer_posterior_wells')
    expect(node).toHaveAttribute('data-discovery-state', 'active')
    expect(screen.queryByText(/unresolved/i)).not.toBeInTheDocument()
    fireEvent.click(node)
    expect(screen.getByTestId('config-panel')).toHaveTextContent('infer_posterior_wells')
  })

  it('does not mistake an unavailable different branch for the explicit call source', () => {
    renderCanvas({
      workflowSourceId: sources[0].source_id,
      dagSpecOverride: {
        nodes: [{
          ...dagSpec.nodes[2],
          code_ref: null,
          authored_code_selector: {
            repo_url: sources[1].repo_url!,
            branch_name: 'experiment/posterior',
          },
        }],
      },
    })
    const node = screen.getByTestId('node-offline-node')
    expect(node).toHaveAttribute('data-discovery-state', 'missing')
    expect(node).toHaveAttribute('data-discovery-message', expect.stringContaining('branch "experiment/posterior"'))
    expect(screen.queryByText(/repo unavailable/)).not.toBeInTheDocument()
  })

  it('blocks missing nodes but keeps source-unavailable nodes inspectable', () => {
    renderCanvas()

    fireEvent.click(screen.getByTestId('node-missing-node'))
    expect(screen.queryByTestId('config-panel')).not.toBeInTheDocument()

    fireEvent.click(screen.getByTestId('node-offline-node'))
    expect(screen.getByTestId('config-panel')).toHaveTextContent('offline-node')
  })

  it('opens run preparation from both workflow interface nodes', () => {
    const onRunPipeline = vi.fn()
    renderCanvas({
      inputsNodeInputs: [{ name: 'seed', type: 'integer' }],
      outputsNodeOutputs: ['summary'],
      onRunPipeline,
    })

    fireEvent.click(screen.getByTestId('node-__inputs__'))
    expect(onRunPipeline).toHaveBeenCalledTimes(1)

    fireEvent.click(screen.getByTestId('node-__outputs__'))
    expect(onRunPipeline).toHaveBeenCalledTimes(2)
    expect(screen.queryByTestId('config-panel')).not.toBeInTheDocument()
  })

  it('renders effective published snapshot nodes as inspectable fallback discovery data', () => {
    renderCanvas({
      dagSpecOverride: {
        nodes: [dagSpec.nodes[0]],
        edges: [],
      },
      blocks: activeBlocks,
      discoverySources: [
        {
          ...sources[0],
          availability: 'effective_published',
          availability_label: 'verified snapshot',
          availability_tone: 'waiting',
          is_active: true,
          can_edit_config: false,
          sdk_versions: {},
          commit_sha: 'c0cb1a5c0cb1a5c0cb1a5c0cb1a5c0cb1a5c0cb1a5',
        },
      ],
    })

    const node = screen.getByTestId('node-active-node')
    expect(node).toHaveAttribute('data-discovery-state', 'source_unavailable')
    expect(node).toHaveAttribute('data-discovery-message', expect.stringContaining('published snapshot'))
    expect(screen.getByText('1 repo unavailable')).toBeInTheDocument()

    fireEvent.click(node)
    expect(screen.getByTestId('config-panel')).toHaveTextContent('active-node')
  })

  it('keeps exact path semantics for same-id blocks at different paths', () => {
    renderCanvas({
      dagSpecOverride: {
        nodes: [dagSpec.nodes[1]],
        edges: [],
      },
      blocks: [
        { block_key: "blocks/evaluate_v2.py:evaluate",
          entrypoint: 'evaluate',
          name: 'evaluate',
          file_path: 'blocks/evaluate_v2.py',
          inputs: [],
          outputs: [],
          config: null,
          description: null,
          language: 'python',
          source_id: 'attachment:attachment-active',
          source_kind: 'attachment',
          workspace_id: '77777777-7777-7777-7777-777777777777',
          attachment_id: 'attachment-active',
          repo_url: 'https://github.com/test/active.git',
        },
      ],
    })

    expect(screen.getByTestId('node-missing-node')).toHaveAttribute('data-discovery-state', 'missing')
    expect(screen.getByTestId('node-missing-node')).toHaveAttribute(
      'data-discovery-message',
      expect.stringContaining('not present in active discovery'),
    )
  })

  it('fails closed for duplicate-repo blocks and uses an exact workflow source when supplied', () => {
    const duplicateSource = {
      ...sources[0],
      source_id: 'attachment:attachment-second',
      attachment_id: 'attachment-second',
      branch_name: 'feature/second',
    }
    const duplicateBlock = {
      ...activeBlocks[0],
      source_id: duplicateSource.source_id,
      attachment_id: duplicateSource.attachment_id,
    }
    const duplicateSources = [sources[0], duplicateSource]
    const duplicateBlocks = [activeBlocks[0], duplicateBlock]
    const exactDag = {
      nodes: [dagSpec.nodes[0]],
      edges: [],
    }

    const ambiguous = renderCanvas({
      dagSpecOverride: exactDag,
      blocks: duplicateBlocks,
      discoverySources: duplicateSources,
    })
    const ambiguousNode = screen.getByTestId('node-active-node')
    expect(ambiguousNode).toHaveAttribute('data-discovery-state', 'missing')
    expect(ambiguousNode).toHaveAttribute(
      'data-discovery-message',
      expect.stringContaining('multiple attachment sources'),
    )
    fireEvent.click(ambiguousNode)
    expect(screen.queryByTestId('config-panel')).not.toBeInTheDocument()
    ambiguous.unmount()

    renderCanvas({
      dagSpecOverride: exactDag,
      blocks: duplicateBlocks,
      discoverySources: duplicateSources,
      workflowSourceId: duplicateSource.source_id,
    })
    const exactNode = screen.getByTestId('node-active-node')
    expect(exactNode).toHaveAttribute('data-discovery-state', 'active')
    fireEvent.click(exactNode)
    expect(screen.getByTestId('config-panel')).toHaveTextContent(
      `active-node:${duplicateSource.source_id}`,
    )
  })

  it('only shift-attaches active nodes', () => {
    renderCanvas({ workflowSourceId: sources[0].source_id })

    fireEvent.click(screen.getByTestId('node-active-node'), { shiftKey: true })
    expect(addAttachmentSpy).toHaveBeenCalledWith({
      type: 'node',
      attachmentId: 'attachment-active',
      workflowKey: 'workflows/main.py:main',
      nodeId: 'active-node',
      label: 'Train',
      blockKey: 'blocks/train.py:train',
    })
    expect(screen.queryByTestId('config-panel')).not.toBeInTheDocument()

    addAttachmentSpy.mockClear()
    fireEvent.click(screen.getByTestId('node-offline-node'), { shiftKey: true })
    expect(addAttachmentSpy).not.toHaveBeenCalled()
    expect(screen.getByTestId('config-panel')).toHaveTextContent('offline-node')
  })

  it('renders a workflows registry button and opens the workflows tab', () => {
    const onOpenRegistry = vi.fn()

    renderCanvas({
      onOpenRegistry,
      registryCounts: {
        workflows: 2,
        blocks: 1,
        inspectors: 1,
      },
    })

    const workflowsButton = screen.getByRole('button', { name: '2 Workflows' })
    expect(workflowsButton).toBeEnabled()

    fireEvent.click(workflowsButton)
    expect(onOpenRegistry).toHaveBeenCalledWith('workflows')
  })

  it('disables workflow registry access while discovery is loading or empty', () => {
    const onOpenRegistry = vi.fn()
    const { rerender } = renderCanvas({
      onOpenRegistry,
      registryCounts: {
        workflows: 2,
        blocks: 1,
        inspectors: 1,
      },
      isDiscoveryLoading: true,
    })

    expect(screen.getByRole('button', { name: '2 Workflows' })).toBeDisabled()

    rerender(
      <EditableDagCanvas
        dagSpec={dagSpec}
        onOpenRegistry={onOpenRegistry}
        registryCounts={{
          workflows: 0,
          blocks: 1,
          inspectors: 1,
        }}
        blocks={activeBlocks}
        sources={sources}
        isDiscoveryLoading={false}
      />,
    )

    expect(screen.getByRole('button', { name: '0 Workflows' })).toBeDisabled()
  })

  it('keeps edge markers rendered across repeated same-structure rerenders', () => {
    const { rerender } = renderCanvas()

    expect(screen.getByTestId('edge-e-0')).toHaveAttribute('data-marker-type', 'arrow-closed')
    expect(screen.getByTestId('edge-e-0')).toHaveAttribute('data-marker-color', '#D4AF37')

    rerender(
      <EditableDagCanvas
        dagSpec={dagSpec}
        blocks={activeBlocks}
        sources={[...sources]}
        isDiscoveryLoading={false}
      />,
    )

    expect(screen.getByTestId('edge-e-0')).toHaveAttribute('data-marker-type', 'arrow-closed')
    expect(screen.getByTestId('edge-e-0')).toHaveAttribute('data-marker-color', '#D4AF37')
  })

  it('uses diff-based React Flow sync instead of full node and edge replacement on same-structure updates', () => {
    renderCanvas()

    const nodesUpdater = setNodesStateSpy.mock.calls.at(-1)?.[0]
    const edgesUpdater = setEdgesStateSpy.mock.calls.at(-1)?.[0]

    expect(nodesUpdater).toEqual(expect.any(Function))
    expect(edgesUpdater).toEqual(expect.any(Function))

    const previousNodes = [
      {
        id: 'active-node',
        data: {
          label: 'Train',
          filePath: 'blocks/train.py',
          kind: undefined,
          role: undefined,
          childCount: null,
          execution: deriveNodePresentation(),
          isAttached: false,
          discoveryState: 'active',
          discoveryMessage: null,
          canAttach: true,
        },
      },
      {
        id: 'missing-node',
        data: {
          label: 'Evaluate',
          filePath: 'blocks/evaluate.py',
          kind: undefined,
          role: undefined,
          childCount: null,
          execution: deriveNodePresentation(),
          isAttached: false,
          discoveryState: 'missing',
          discoveryMessage: 'This node is not present in active discovery for "https://github.com/test/active.git" in the current selected surface. It may have been renamed, deleted, or moved.',
          canAttach: false,
        },
      },
      {
        id: 'offline-node',
        data: {
          label: 'Offline',
          filePath: 'blocks/offline.py',
          kind: undefined,
          role: undefined,
          childCount: null,
          execution: deriveNodePresentation(),
          isAttached: false,
          discoveryState: 'source_unavailable',
          discoveryMessage: 'Attachment source "https://github.com/test/offline.git" is disconnected, so this node is outside active discovery for the current selected surface.',
          canAttach: false,
          visualKind: null,
        },
      },
    ]
    const previousEdges = [
      {
        id: 'e-0',
        source: 'active-node',
        target: 'missing-node',
        style: {
          stroke: '#2A2A30',
          strokeWidth: 2,
        },
        markerEnd: {
          type: 'arrow-closed',
          width: 16,
          height: 16,
          color: '#D4AF37',
        },
      },
    ]

    expect(nodesUpdater(previousNodes)).toBe(previousNodes)
    expect(edgesUpdater(previousEdges)).toBe(previousEdges)
  })
})
