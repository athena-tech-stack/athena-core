import { beforeEach, describe, expect, it, vi } from 'vitest'
import { render, screen, waitFor, within } from '@testing-library/react'
import userEvent from '@testing-library/user-event'

import ArtifactTree from '../ArtifactTree'
import type {
  Artifact,
  DeletedExecutionOutput,
  RunAttemptProjection,
  RunRuntimeChildProjection,
} from '@/types'

const mockUseArtifactExplorer = vi.fn()
const mockUseArtifact = vi.fn()
const mockUseArtifactLineage = vi.fn()
const mockAcquireArtifactDownload = vi.fn()
const mockUseAgentAttachmentsOptional = vi.fn(() => null)

vi.mock('@/api/hooks', () => ({
  acquireArtifactDownload: (...args: unknown[]) =>
    mockAcquireArtifactDownload(...args),
  useArtifactExplorer: (...args: unknown[]) => mockUseArtifactExplorer(...args),
  useArtifact: (...args: unknown[]) => mockUseArtifact(...args),
  useArtifactLineage: (...args: unknown[]) => mockUseArtifactLineage(...args),
}))

vi.mock('@/context/AgentAttachmentContext', () => ({
  useAgentAttachmentsOptional: () => mockUseAgentAttachmentsOptional(),
}))

vi.mock('@/hooks/useShiftKey', () => ({
  useShiftKey: () => false,
}))

function buildArtifact(overrides: Partial<Artifact> = {}): Artifact {
  return {
    id: overrides.id ?? 'artifact-1',
    producer_attempt: overrides.producer_attempt ?? null,
    output_node_id: overrides.output_node_id ?? null,
    content_hash:
      overrides.content_hash === undefined ? 'hash-1' : overrides.content_hash,
    lab_id: overrides.lab_id ?? 'lab-1',
    run_id: overrides.run_id === undefined ? 'run-1' : overrides.run_id,
    source_state: overrides.source_state ?? (overrides.run_id === null ? 'none' : 'available'),
    node_id: overrides.node_id === undefined ? 'train' : overrides.node_id,
    created_by: overrides.created_by === undefined ? null : overrides.created_by,
    name: overrides.name ?? 'artifact.bin',
    format: overrides.format ?? null,
    mime_type: overrides.mime_type ?? 'application/octet-stream',
    size_bytes: overrides.size_bytes ?? 128,
    tags: overrides.tags ?? [],
    metadata: overrides.metadata ?? {},
    source_kind: overrides.source_kind ?? 'managed',
    external_uri: overrides.external_uri ?? null,
    provider_connection_id:
      overrides.provider_connection_id === undefined
        ? null
        : overrides.provider_connection_id,
    provider_connection_name:
      overrides.provider_connection_name === undefined
        ? null
        : overrides.provider_connection_name,
    data_access_kind: overrides.data_access_kind ?? 'direct_url',
    data_access_reason: overrides.data_access_reason ?? 'managed',
    params_hash: overrides.params_hash === undefined ? null : overrides.params_hash,
    code_sha: overrides.code_sha === undefined ? null : overrides.code_sha,
    reuse: overrides.reuse === undefined ? null : overrides.reuse,
    created_at: overrides.created_at ?? '2026-03-21T00:00:00Z',
  }
}

function buildRunNodeProjection(
  overrides: Partial<RunAttemptProjection> = {},
): RunAttemptProjection {
  return {
    id: overrides.id ?? 'step-attempt-1',
    node_id: overrides.node_id ?? 'train',
    attempt_number: overrides.attempt_number ?? 1,
    status: overrides.status ?? 'completed',
    started_at: overrides.started_at ?? '2026-03-21T00:00:00Z',
    completed_at: overrides.completed_at ?? '2026-03-21T00:05:00Z',
    error_message: overrides.error_message ?? null,
    created_at: overrides.created_at ?? '2026-03-21T00:00:00Z',
    resolution: overrides.resolution ?? 'executed',
    source_run_id: overrides.source_run_id ?? null,
    deleted_outputs: overrides.deleted_outputs ?? null,
  }
}

function buildDeletedOutput(
  overrides: Partial<DeletedExecutionOutput> = {},
): DeletedExecutionOutput {
  return {
    id: overrides.id ?? 'execution-output-1',
    output_name: overrides.output_name ?? 'model',
    delivery_kind: overrides.delivery_kind ?? 'data',
    name: overrides.name ?? 'model.pkl',
    size_bytes: overrides.size_bytes ?? 128,
    deleted_at: overrides.deleted_at ?? '2026-03-22T00:00:00Z',
    deleted_reason: overrides.deleted_reason ?? 'artifact_deleted',
  }
}

function setArtifacts(
  artifacts: Artifact[],
  options: { total?: number; hasNextPage?: boolean } = {},
) {
  mockUseArtifactExplorer.mockReturnValue({
    data: {
      pages: [
        {
          artifacts,
          total: options.total ?? artifacts.length,
          has_more: options.hasNextPage ?? false,
          offset: 0,
        },
      ],
      pageParams: [0],
    },
    isLoading: false,
    isError: false,
    hasNextPage: options.hasNextPage ?? false,
    fetchNextPage: vi.fn(),
    isFetchingNextPage: false,
    refetch: vi.fn(),
  })
}

beforeEach(() => {
  vi.clearAllMocks()
  setArtifacts([])
  mockUseArtifact.mockReturnValue({ data: undefined, isLoading: false })
  mockUseArtifactLineage.mockReturnValue({
    data: {
      artifact_id: 'artifact-1',
      artifact_name: 'artifact.bin',
      availability: 'available',
      inputs: [],
      outputs: [],
    },
    isLoading: false,
    isError: false,
    refetch: vi.fn(),
  })
  mockUseAgentAttachmentsOptional.mockReturnValue(null)
})

describe('ArtifactTree', () => {
  it.each([
    ['producer_history_deleted', 'Producer history was deleted. Input lineage is unavailable.'],
    ['no_producer', 'No producing attempt is recorded for this artifact.'],
  ])('explains %s while keeping surviving consumers visible', async (availability, message) => {
    setArtifacts([buildArtifact()])
    mockUseArtifactLineage.mockReturnValue({
      data: {
        artifact_id: 'artifact-1', artifact_name: 'artifact.bin', availability,
        inputs: [],
        outputs: [{ id: 'consumer', name: 'consumer.json', run_id: 'run-2', node_id: 'consume', created_at: '2026-03-20T00:00:00Z' }],
      },
      isLoading: false, isError: false, refetch: vi.fn(),
    })
    render(<ArtifactTree runId="run-1" labId="lab-1" />)
    expect(await screen.findByText(message)).toBeInTheDocument()
    expect(screen.getByRole('button', { name: 'Select consumer.json' })).toBeInTheDocument()
  })

  it('uses the shared compact empty state', () => {
    render(<ArtifactTree runId="run-1" labId="lab-1" />)

    expect(
      screen.getByRole('heading', { name: 'No artifacts yet', level: 3 }),
    ).toBeInTheDocument()
    expect(
      screen.getByText(
        'Artifacts will appear here as the run produces outputs',
      ),
    ).toBeInTheDocument()
  })

  it('does not project a failed artifact read as an empty run', async () => {
    const refetch = vi.fn()
    mockUseArtifactExplorer.mockReturnValue({
      data: undefined,
      isLoading: false,
      isError: true,
      hasNextPage: false,
      fetchNextPage: vi.fn(),
      isFetchingNextPage: false,
      refetch,
    })

    render(<ArtifactTree runId="run-1" labId="lab-1" />)

    expect(screen.getByRole('heading', { name: 'Could not load artifacts' })).toBeInTheDocument()
    expect(screen.queryByRole('heading', { name: 'No artifacts yet' })).not.toBeInTheDocument()
    await userEvent.setup().click(screen.getByRole('button', { name: 'Retry' }))
    expect(refetch).toHaveBeenCalledOnce()
  })

  it('keeps cached lineage visible when its background refresh fails', async () => {
    setArtifacts([buildArtifact()])
    mockUseArtifactLineage.mockReturnValue({
      data: {
        artifact_id: 'artifact-1',
        artifact_name: 'artifact.bin',
        availability: 'available',
        inputs: [{
          id: 'artifact-input',
          name: 'input.json',
          run_id: 'run-1',
    source_state: 'available',
          node_id: 'prepare',
          created_at: '2026-03-20T00:00:00Z',
        }],
        outputs: [],
      },
      isLoading: false,
      isError: true,
      refetch: vi.fn(),
    })

    render(<ArtifactTree runId="run-1" labId="lab-1" />)

    expect(await screen.findByRole('button', { name: 'Select input.json' })).toBeInTheDocument()
    expect(screen.queryByText('Lineage is unavailable.')).not.toBeInTheDocument()
  })

  it('presents producer folders as a filesystem and details the selected artifact', async () => {
    const onNavigateToRun = vi.fn()
    setArtifacts([
      buildArtifact({
        id: 'artifact-metrics',
        run_id: 'run-source-metrics',
        name: 'metrics.json',
        mime_type: 'application/json',
      }),
      buildArtifact({
        id: 'artifact-weights',
        name: 'weights.pkl',
      }),
      buildArtifact({ id: 'artifact-lr', name: 'lr.json' }),
    ])

    render(
      <ArtifactTree
        runId="run-1"
        labId="lab-1"
        onNavigateToRun={onNavigateToRun}
      />,
    )

    const explorer = await screen.findByRole('complementary', {
      name: 'Artifact files',
    })
    expect(within(explorer).getByText('train')).toBeInTheDocument()
    expect(within(explorer).getByText('metrics.json')).toBeInTheDocument()
    expect(within(explorer).getByText('weights.pkl')).toBeInTheDocument()
    expect(within(explorer).getByText('lr.json')).toBeInTheDocument()
    expect(
      within(explorer).queryByRole('heading', { name: 'Artifacts' }),
    ).not.toBeInTheDocument()
    expect(
      screen.getByRole('main', { name: 'Selected artifact' }),
    ).toHaveTextContent('metrics.json')
    expect(
      screen.getByRole('main', { name: 'Selected artifact' }),
    ).toHaveTextContent('application/json')
    expect(
      screen.queryByRole('button', { name: /view run/i }),
    ).not.toBeInTheDocument()
    expect(screen.queryByText('No declared inputs')).not.toBeInTheDocument()
    expect(screen.queryByText('No known consumers')).not.toBeInTheDocument()
    expect(screen.queryByText('managed://artifacts')).not.toBeInTheDocument()
  })

  it.each([
    ['runtime/11111111-1111-1111-1111-111111111111/root', 'runtime/22222222-2222-2222-2222-222222222222/root'],
    ['opaque-eval-node', 'opaque-frame-node'],
  ])('uses projected call labels and hierarchy for opaque node IDs (%s)', async (evalNodeId, frameNodeId) => {
    const user = userEvent.setup()
    const executionNode = {} as RunRuntimeChildProjection['children'][number]['execution_node']
    setArtifacts([
      buildArtifact({ id: 'checkpoint', node_id: 'train', name: 'checkpoint.bin' }),
      buildArtifact({ id: 'frame', node_id: frameNodeId, name: 'frame.bin' }),
    ])

    render(
      <ArtifactTree
        runId="run-1"
        labId="lab-1"
        runGraph={{ nodes: [{ id: 'train', label: 'train_patchformer' }] }}
        runtimeChildProjections={{
          train: {
            graph: {},
            children: [{
              attempt_id: 'eval-attempt', node_id: evalNodeId,
              role: 'leaf', status: 'succeeded', label: 'eval_patchformer',
              execution_node: executionNode,
            }],
          },
          [evalNodeId]: {
            graph: {},
            children: [{
              attempt_id: 'frame-attempt', node_id: frameNodeId,
              role: 'leaf', status: 'succeeded', label: 'register_eval_frame',
              execution_node: executionNode,
            }],
          },
        }}
      />,
    )

    const explorer = await screen.findByRole('complementary', { name: 'Artifact files' })
    const trainFolder = within(explorer).getByRole('button', { name: /train_patchformer/ })
    const evalFolder = within(explorer).getByRole('button', { name: /^eval_patchformer\s*1 item$/ })
    const frameFolder = within(explorer).getByRole('button', { name: /^register_eval_frame\s*1 item$/ })
    expect(within(trainFolder.parentElement!.parentElement!).getByText('eval_patchformer'))
      .toBeInTheDocument()
    expect(within(evalFolder.parentElement!.parentElement!).getByText('register_eval_frame'))
      .toBeInTheDocument()
    expect(within(frameFolder.parentElement!.parentElement!).getByText('frame.bin'))
      .toBeInTheDocument()
    expect(within(explorer).getByText('checkpoint.bin')).toBeInTheDocument()

    await user.click(evalFolder)
    expect(within(explorer).queryByText('frame.bin')).not.toBeInTheDocument()
    expect(within(explorer).getByText('checkpoint.bin')).toBeInTheDocument()
  })

  it('focuses the artifact selected by an owning Run surface', async () => {
    setArtifacts([
      buildArtifact({ id: 'artifact-first', name: 'first.json' }),
      buildArtifact({ id: 'artifact-target', name: 'target.json' }),
    ])

    render(
      <ArtifactTree
        runId="run-1"
        labId="lab-1"
        artifactOpenRequest={{ version: 1, runId: "run-1", artifactId: "artifact-target" }}
      />,
    )

    expect(await screen.findByRole('main', { name: 'Selected artifact' }))
      .toHaveTextContent('target.json')
  })

  it('highlights the visible usage when a workflow return precedes it', async () => {
    const target = buildArtifact({ id: 'artifact-target', name: 'target.json' })
    setArtifacts([
      buildArtifact({ ...target, output_node_id: '__workflow__' }),
      buildArtifact({ ...target, output_node_id: 'train' }),
    ])
    render(<ArtifactTree runId="run-1" labId="lab-1" artifactOpenRequest={{ version: 1, runId: 'run-1', artifactId: target.id }} />)
    const explorer = screen.getByRole('complementary', { name: 'Artifact files' })
    expect(within(explorer).getByText('target.json').closest('button')).toHaveAttribute('aria-pressed', 'true')
  })

  it('highlights a referenced artifact owned by another run', async () => {
    const target = buildArtifact({ id: 'artifact-target', name: 'target.json', run_id: 'producer-run', output_node_id: 'train' })
    setArtifacts([target])
    mockUseArtifact.mockReturnValue({ data: target, isLoading: false, isError: false })
    render(<ArtifactTree runId="run-1" labId="lab-1" artifactOpenRequest={{ version: 1, runId: 'run-1', artifactId: target.id }} />)
    const explorer = screen.getByRole('complementary', { name: 'Artifact files' })
    expect(within(explorer).getByText('target.json').closest('button')).toHaveAttribute('aria-pressed', 'true')
  })

  it('loads the visible usage when the focused artifact is initially only a workflow return', async () => {
    const target = buildArtifact({ id: 'artifact-target', name: 'target.json' })
    const workflowReturn = buildArtifact({ ...target, output_node_id: '__workflow__' })
    setArtifacts([workflowReturn], { hasNextPage: true })
    const fetchNextPage = mockUseArtifactExplorer().fetchNextPage
    const request = { version: 1, runId: 'run-1', artifactId: target.id }
    const { rerender } = render(<ArtifactTree runId="run-1" labId="lab-1" artifactOpenRequest={request} />)
    await waitFor(() => expect(fetchNextPage).toHaveBeenCalled())
    setArtifacts([workflowReturn, buildArtifact({ ...target, output_node_id: 'train' })])
    rerender(<ArtifactTree runId="run-1" labId="lab-1" artifactOpenRequest={request} />)
    const explorer = screen.getByRole('complementary', { name: 'Artifact files' })
    expect(within(explorer).getByText('target.json').closest('button')).toHaveAttribute('aria-pressed', 'true')
  })

  it('consumes each navigation once and refocuses repeated links with a new version', async () => {
    const user = userEvent.setup()
    setArtifacts([
      buildArtifact({ id: 'artifact-first', name: 'first.json' }),
      buildArtifact({ id: 'artifact-target', name: 'target.json' }),
    ])
    const request = { version: 1, runId: 'run-1', artifactId: 'artifact-target' }
    const { rerender } = render(<ArtifactTree runId="run-1" labId="lab-1" artifactOpenRequest={request} />)
    expect(screen.getByRole('main', { name: 'Selected artifact' })).toHaveTextContent('target.json')
    await user.click(within(screen.getByRole('complementary', { name: 'Artifact files' })).getByText('first.json'))
    rerender(<ArtifactTree runId="run-1" labId="lab-1" artifactOpenRequest={{ ...request }} />)
    expect(screen.getByRole('main', { name: 'Selected artifact' })).toHaveTextContent('first.json')
    rerender(<ArtifactTree runId="run-1" labId="lab-1" artifactOpenRequest={{ ...request, version: 2 }} />)
    expect(screen.getByRole('main', { name: 'Selected artifact' })).toHaveTextContent('target.json')
    rerender(<ArtifactTree runId="run-2" labId="lab-1" />)
    rerender(<ArtifactTree runId="run-1" labId="lab-1" />)
    expect(screen.getByRole('main', { name: 'Selected artifact' })).toHaveTextContent('first.json')
  })

  it('preserves selection on a failed refresh and reconciles it after successful removal', async () => {
    const user = userEvent.setup()
    const first = buildArtifact({ id: 'artifact-first', name: 'first.json' })
    const second = buildArtifact({ id: 'artifact-second', name: 'second.json' })
    setArtifacts([first, second])

    const { rerender } = render(<ArtifactTree runId="run-1" labId="lab-1" />)
    await user.click(await screen.findByText('second.json'))
    expect(screen.getByRole('main', { name: 'Selected artifact' }))
      .toHaveTextContent('second.json')

    mockUseArtifactExplorer.mockReturnValue({
      data: {
        pages: [{ artifacts: [first, second], total: 2, has_more: false, offset: 0 }],
        pageParams: [0],
      },
      isLoading: false,
      isError: true,
      hasNextPage: false,
      fetchNextPage: vi.fn(),
      isFetchingNextPage: false,
      refetch: vi.fn(),
    })
    rerender(<ArtifactTree runId="run-1" labId="lab-1" />)
    expect(screen.getByRole('main', { name: 'Selected artifact' }))
      .toHaveTextContent('second.json')

    setArtifacts([first])
    rerender(<ArtifactTree runId="run-1" labId="lab-1" />)
    await waitFor(() => {
      expect(screen.getByRole('main', { name: 'Selected artifact' }))
        .toHaveTextContent('first.json')
    })
  })

  it('orders producer folders by step attempts without an aggregate source-run control', async () => {
    setArtifacts([
      buildArtifact({
        id: 'artifact-score',
        node_id: 'score',
        name: 'score.json',
      }),
      buildArtifact({
        id: 'artifact-train',
        node_id: 'train',
        name: 'model.pkl',
      }),
    ])

    render(
      <ArtifactTree
        runId="run-1"
        labId="lab-1"
        attempts={[
          buildRunNodeProjection({
            id: 'attempt-train',
            node_id: 'train',
            resolution: 'cached',
            source_run_id: 'run-source-1',
          }),
          buildRunNodeProjection({ id: 'attempt-score', node_id: 'score' }),
        ]}
      />,
    )

    const explorer = await screen.findByRole('complementary', {
      name: 'Artifact files',
    })
    const trainStep = within(explorer).getByText('train')
    const scoreStep = within(explorer).getByText('score')
    expect(
      trainStep.compareDocumentPosition(scoreStep) &
        Node.DOCUMENT_POSITION_FOLLOWING,
    ).toBeTruthy()

    expect(
      within(explorer).queryByRole('button', {
        name: 'View source run for train',
      }),
    ).not.toBeInTheDocument()
  })

  it.each([['cached-node', 'seeded-node'], ['same-node', 'same-node']])('selects exact usage under %s/%s and preserves producer navigation', async (cachedNode, seededNode) => {
    const user = userEvent.setup()
    const navigate = vi.fn()
    const cached = buildArtifact({
      id: 'shared', name: 'shared.json', run_id: 'producer-run', node_id: 'producer',
      output_node_id: cachedNode,
      reuse: { kind: 'cached', source_run_id: 'producer-run', source_artifact_id: 'shared' },
    })
    const seeded = buildArtifact({ ...cached, output_node_id: seededNode,
      reuse: { kind: 'seeded', source_run_id: 'producer-run', source_artifact_id: 'shared' },
    })
    setArtifacts([cached, seeded])
    const view = render(<ArtifactTree runId="run-1" labId="lab-1" onNavigateToRun={navigate} />)
    const explorer = await screen.findByRole('complementary', { name: 'Artifact files' })
    const rows = within(explorer).getAllByRole('button', { name: /shared.json application/ })
    await user.click(rows[0])
    expect(rows[0]).toHaveAttribute('aria-pressed', 'true')
    expect(rows[0].parentElement).toHaveClass('border-purple-400', 'bg-purple-500/10')
    expect(rows[1]).toHaveAttribute('aria-pressed', 'false')
    const details = screen.getByRole('main', { name: 'Selected artifact' })
    expect(within(details).getByRole('button', { name: /View source for/ })).toHaveClass('text-purple-400')
    await user.click(rows[1])
    expect(rows[0]).toHaveAttribute('aria-pressed', 'false')
    expect(rows[1]).toHaveAttribute('aria-pressed', 'true')
    expect(rows[1].parentElement).toHaveClass('border-blue-400', 'bg-blue-500/10')
    expect(within(details).getByRole('button', { name: /View source for/ })).toHaveClass('text-blue-400')
    await user.click(within(details).getByRole('button', { name: 'View source for shared.json' }))
    expect(navigate).toHaveBeenLastCalledWith('producer-run', 'shared')
    // Removing this usage must not retain its details merely because X is still listed elsewhere.
    setArtifacts([cached])
    view.rerender(<ArtifactTree runId="run-1" labId="lab-1" onNavigateToRun={navigate} />)
    await waitFor(() => expect(within(details).getByRole('button', { name: /View source for/ })).toHaveClass('text-purple-400'))
  })

  it('navigates each cached artifact to its exact source artifact', async () => {
    const user = userEvent.setup()
    const onNavigateToRun = vi.fn()
    setArtifacts([
      buildArtifact({
        id: 'artifact-model',
        run_id: 'run-source-model',
        name: 'model.pkl',
        reuse: {
          kind: 'cached',
          source_run_id: 'run-source-model',
          source_artifact_id: 'artifact-source-model',
        },
      }),
      buildArtifact({
        id: 'artifact-metrics',
        run_id: 'run-source-metrics',
        name: 'metrics.json',
        reuse: {
          kind: 'cached',
          source_run_id: 'run-source-metrics',
          source_artifact_id: 'artifact-source-metrics',
        },
      }),
    ])

    render(
      <ArtifactTree
        runId="run-1"
        labId="lab-1"
        onNavigateToRun={onNavigateToRun}
        attempts={[
          buildRunNodeProjection({
            node_id: 'train',
            resolution: 'cached',
            source_run_id: null,
          }),
        ]}
      />,
    )

    const explorer = await screen.findByRole('complementary', {
      name: 'Artifact files',
    })
    await user.click(
      within(explorer).getByRole('button', {
        name: 'View source for model.pkl',
      }),
    )
    expect(onNavigateToRun).toHaveBeenLastCalledWith(
      'run-source-model',
      'artifact-model',
    )

    await user.click(within(explorer).getByText('metrics.json'))
    const details = screen.getByRole('main', { name: 'Selected artifact' })
    expect(within(details).getByRole('button', { name: /View source for/ })).toHaveClass('text-purple-400')
    await user.click(
      within(details).getByRole('button', {
        name: 'View source for metrics.json',
      }),
    )
    expect(onNavigateToRun).toHaveBeenLastCalledWith(
      'run-source-metrics',
      'artifact-metrics',
    )
  })

  it('accents cached artifacts from exact reuse without requiring a source run', async () => {
    setArtifacts([
      buildArtifact({
        id: 'artifact-score',
        node_id: 'score',
        name: 'score.json',
      }),
      buildArtifact({
        id: 'artifact-train',
        node_id: 'train',
        name: 'model.pkl',
        reuse: {
          kind: 'cached',
          source_run_id: null,
          source_artifact_id: null,
        },
      }),
    ])

    render(
      <ArtifactTree
        runId="run-1"
        labId="lab-1"
        attempts={[
          buildRunNodeProjection({ id: 'attempt-score', node_id: 'score' }),
          buildRunNodeProjection({
            id: 'attempt-train',
            node_id: 'train',
            resolution: 'cached',
            source_run_id: null,
          }),
        ]}
      />,
    )

    const explorer = await screen.findByRole('complementary', {
      name: 'Artifact files',
    })
    const cachedFolder = within(explorer).getByRole('button', {
      name: 'train, cached artifacts',
    })
    expect(cachedFolder.parentElement).toHaveClass('border-purple-400/40')

    const cachedFileButton = within(explorer)
      .getByText('model.pkl')
      .closest('button')
    expect(cachedFileButton?.parentElement).toHaveClass(
      'border-purple-400/25',
    )
    expect(cachedFileButton?.querySelector('svg')).toHaveClass(
      'text-purple-400',
    )
    expect(
      within(explorer).queryByRole('button', {
        name: 'View source run for train',
      }),
    ).not.toBeInTheDocument()
  })

  it('omits workflow return references without hiding the node usage or standalone registrations', async () => {
    const original = buildArtifact({ id: 'shared', name: 'shared.json', run_id: 'source-run', output_node_id: 'train' })
    setArtifacts([
      original,
      buildArtifact({ ...original, output_node_id: '__workflow__' }),
      buildArtifact({ id: 'workflow-only', name: 'workflow-only.json', run_id: 'source-run', output_node_id: '__workflow__' }),
      buildArtifact({ id: 'diagnostic', name: 'diagnostic.txt', node_id: 'train' }),
    ])
    render(<ArtifactTree runId="run-1" labId="lab-1" />)
    const explorer = await screen.findByRole('complementary', { name: 'Artifact files' })
    expect(within(explorer).getAllByText('shared.json')).toHaveLength(1)
    expect(within(explorer).getByText('diagnostic.txt')).toBeInTheDocument()
    expect(within(explorer).queryByText('__workflow__')).not.toBeInTheDocument()
    expect(within(explorer).queryByText('workflow-only.json')).not.toBeInTheDocument()
  })

  it('keeps pagination available when a page contains only workflow returns', async () => {
    const user = userEvent.setup()
    setArtifacts([buildArtifact({ output_node_id: '__workflow__' })], { hasNextPage: true })
    const fetchNextPage = mockUseArtifactExplorer().fetchNextPage
    render(<ArtifactTree runId="run-1" labId="lab-1" />)
    await user.click(screen.getByRole('button', { name: /Load more/ }))
    expect(fetchNextPage).toHaveBeenCalledOnce()
    expect(screen.queryByText('__workflow__')).not.toBeInTheDocument()
  })

  it('opens a focused artifact even without a visible producer folder', async () => {
    const artifact = buildArtifact({ id: 'focused', node_id: '__workflow__', name: 'run-result.json' })
    setArtifacts([artifact])
    render(<ArtifactTree runId="run-1" labId="lab-1" artifactOpenRequest={{ version: 1, runId: "run-1", artifactId: "focused" }} />)
    const details = await screen.findByRole('main', { name: 'Selected artifact' })
    expect(within(details).getByRole('heading', { name: 'run-result.json' })).toBeInTheDocument()
    const explorer = screen.getByRole('complementary', { name: 'Artifact files' })
    expect(within(explorer).queryByText('__workflow__')).not.toBeInTheDocument()
  })

  it.each(['none', 'deleted'] as const)('renders source state %s without a navigation action', async (sourceState) => {
    const artifact = buildArtifact({ id: 'focused-source', name: 'retained.json',
      run_id: sourceState === 'none' ? null : 'deleted-run', source_state: sourceState,
    })
    setArtifacts([])
    mockUseArtifact.mockReturnValue({ data: artifact, isLoading: false, isError: false })
    const navigate = vi.fn()
    render(<ArtifactTree runId="run-1" labId="lab-1" artifactOpenRequest={{ version: 1, runId: "run-1", artifactId: "focused-source" }} onNavigateToRun={navigate} />)
    const details = await screen.findByRole('main', { name: 'Selected artifact' })
    expect(within(details).getByRole('heading', { name: 'retained.json' })).toBeInTheDocument()
    expect(within(details).queryByRole('button', { name: /View source/ })).not.toBeInTheDocument()
    if (sourceState === 'deleted') expect(within(details).getByText('Source deleted')).toBeInTheDocument()
    else expect(within(details).queryByText('Source deleted')).not.toBeInTheDocument()
    expect(navigate).not.toHaveBeenCalled()
  })

  it('links ordinary cross-run outputs to their original artifact and omits local self-links', async () => {
    const user = userEvent.setup()
    const navigate = vi.fn()
    setArtifacts([
      buildArtifact({ id: 'external', name: 'external.json', run_id: 'producer-run', output_node_id: 'choose' }),
      buildArtifact({ id: 'local', name: 'local.json' }),
    ])
    render(<ArtifactTree runId="run-1" labId="lab-1" onNavigateToRun={navigate} />)
    const explorer = await screen.findByRole('complementary', { name: 'Artifact files' })
    const source = within(explorer).getByRole('button', { name: 'View source for external.json' })
    expect(source).toHaveClass('text-green-400')
    await user.click(source)
    expect(navigate).toHaveBeenLastCalledWith('producer-run', 'external')
    expect(within(explorer).queryByRole('button', { name: 'View source for local.json' })).not.toBeInTheDocument()
    const details = screen.getByRole('main', { name: 'Selected artifact' })
    expect(within(details).getAllByRole('button', { name: /View source/ })).toHaveLength(1)
    expect(within(details).queryByText('Cached from')).not.toBeInTheDocument()
    expect(within(details).queryByText('Seeded from')).not.toBeInTheDocument()
  })

  it('selects lineage artifacts by their canonical artifact IDs', async () => {
    const user = userEvent.setup()
    const result = buildArtifact({
      id: 'artifact-result',
      name: 'result.json',
      mime_type: 'application/json',
    })
    const comparison = buildArtifact({
      id: 'artifact-comparison',
      name: 'comparison.svg',
      mime_type: 'image/svg+xml',
    })
    setArtifacts([result])
    mockUseArtifact.mockImplementation((artifactId: string) => ({
      data: artifactId === comparison.id ? comparison : undefined,
      isLoading: false,
    }))
    mockUseArtifactLineage.mockImplementation((artifactId: string) => ({
      data:
        artifactId === result.id
          ? {
              artifact_id: result.id,
              artifact_name: result.name,
              availability: 'available',
              inputs: [
                {
                  id: 'artifact-candidates',
                  name: 'candidates.json',
                  run_id: 'run-1',
                  node_id: 'construct',
                  created_at: '2026-03-20T00:00:00Z',
                },
              ],
              outputs: [
                {
                  id: comparison.id,
                  name: comparison.name,
                  run_id: 'run-2',
                  node_id: 'visualize',
                  created_at: '2026-03-22T00:00:00Z',
                },
              ],
            }
          : {
              artifact_id: artifactId,
              artifact_name: comparison.name,
              availability: 'available',
              inputs: [],
              outputs: [],
            },
      isLoading: false,
      isError: false,
    }))

    render(<ArtifactTree runId="run-1" labId="lab-1" />)

    await user.click(
      await screen.findByRole('button', { name: 'Select comparison.svg' }),
    )

    await waitFor(() => {
      expect(mockUseArtifact).toHaveBeenLastCalledWith('artifact-comparison')
    })
    expect(
      screen.getByRole('main', { name: 'Selected artifact' }),
    ).toHaveTextContent('comparison.svg')
    const detailPane = screen.getByRole('main', {
      name: 'Selected artifact',
    })
    expect(detailPane).toHaveClass('flex', 'min-h-0', 'overflow-hidden')
    expect(detailPane.firstElementChild).toHaveClass(
      'min-h-0',
      'flex-1',
      'overflow-auto',
    )
  })

  it('downloads through the existing human artifact capability', async () => {
    const user = userEvent.setup()
    const artifact = buildArtifact({
      id: 'artifact-download',
      name: 'results.json',
    })
    setArtifacts([artifact])
    mockAcquireArtifactDownload.mockResolvedValue({
      artifact_id: artifact.id,
      delivery_kind: 'signed_url',
      access_url: 'https://storage.example.test/signed-artifact',
      expires_at: '2026-03-21T01:00:00Z',
      content_hash: artifact.content_hash,
      size_bytes: artifact.size_bytes,
    })
    const anchorClick = vi
      .spyOn(HTMLAnchorElement.prototype, 'click')
      .mockImplementation(() => {})

    render(<ArtifactTree runId="run-1" labId="lab-1" />)
    const explorer = await screen.findByRole('complementary', {
      name: 'Artifact files',
    })
    expect(
      within(screen.getByRole('main', { name: 'Selected artifact' }))
        .queryByRole('button', { name: 'Download' }),
    ).not.toBeInTheDocument()
    await user.click(
      within(explorer).getByRole('button', { name: 'Download results.json' }),
    )

    await waitFor(() =>
      expect(mockAcquireArtifactDownload).toHaveBeenCalledWith(
        'artifact-download',
      ),
    )
    expect(anchorClick).toHaveBeenCalledOnce()
    anchorClick.mockRestore()
  })

  it('disables download for reference-only artifacts', async () => {
    setArtifacts([
      buildArtifact({
        name: 'local-reference',
        source_kind: 'external_file',
        data_access_kind: 'reference_only',
        data_access_reason: 'shared_filesystem',
      }),
    ])

    render(<ArtifactTree runId="run-1" labId="lab-1" />)
    const explorer = await screen.findByRole('complementary', {
      name: 'Artifact files',
    })
    expect(
      within(explorer).getByRole('button', {
        name: 'Download local-reference',
      }),
    ).toBeDisabled()
  })

  it('shows deleted execution outputs in their producer folder', async () => {
    const user = userEvent.setup()
    const deleted = buildDeletedOutput({
      id: 'execution-output-deleted',
      name: 'model.pkl',
    })
    setArtifacts([])

    render(
      <ArtifactTree
        runId="run-1"
        labId="lab-1"
        attempts={[
          buildRunNodeProjection({ deleted_outputs: { model: deleted } }),
        ]}
      />,
    )

    await user.click(await screen.findByRole('button', { name: /model\.pkl/i }))
    expect(
      screen.getByRole('main', { name: 'Selected artifact' }),
    ).toHaveTextContent('artifact_deleted')
  })

  it('only shows the attach hint when managed content can be attached', async () => {
    const artifact = buildArtifact({ name: 'metrics.json' })
    setArtifacts([artifact])
    mockUseAgentAttachmentsOptional.mockReturnValue({
      canAttach: false,
      isAttached: () => false,
    })

    const { rerender } = render(<ArtifactTree runId="run-1" labId="lab-1" />)
    const explorer = await screen.findByRole('complementary', {
      name: 'Artifact files',
    })
    expect(
      within(explorer).getByText('metrics.json').closest('[title]'),
    ).toBeNull()

    mockUseAgentAttachmentsOptional.mockReturnValue({
      canAttach: true,
      isAttached: () => false,
    })
    rerender(<ArtifactTree runId="run-1" labId="lab-1" />)

    expect(
      within(explorer).getByText('metrics.json').closest('[title]'),
    ).toHaveAttribute('title', 'Shift+click to attach/detach from agent')
  })

  it('loads additional artifact pages without replacing the current explorer', async () => {
    const user = userEvent.setup()
    const fetchNextPage = vi.fn()
    const artifact = buildArtifact()
    mockUseArtifactExplorer.mockReturnValue({
      data: {
        pages: [
          { artifacts: [artifact], total: 150, has_more: true, offset: 0 },
        ],
        pageParams: [0],
      },
      isLoading: false,
      hasNextPage: true,
      fetchNextPage,
      isFetchingNextPage: false,
    })

    render(<ArtifactTree runId="run-1" labId="lab-1" />)
    await user.click(
      await screen.findByRole('button', { name: 'Load more artifacts' }),
    )

    expect(fetchNextPage).toHaveBeenCalledOnce()
    expect(
      within(
        screen.getByRole('complementary', { name: 'Artifact files' }),
    ).getByText('artifact.bin'),
    ).toBeInTheDocument()
  })

  it('keeps the call hierarchy and updates loaded counts as artifact pages arrive', async () => {
    const childNodeId = 'runtime/33333333-3333-3333-3333-333333333333/root'
    const childArtifact = buildArtifact({ id: 'child', node_id: childNodeId, name: 'child.bin' })
    const parentArtifact = buildArtifact({ id: 'parent', node_id: 'train', name: 'parent.bin' })
    const runtimeChildProjections: Record<string, RunRuntimeChildProjection> = {
      train: {
        graph: {},
        children: [{
          attempt_id: 'child-attempt', node_id: childNodeId,
          role: 'leaf', status: 'succeeded', label: 'eval_patchformer',
          execution_node: {} as RunRuntimeChildProjection['children'][number]['execution_node'],
        }],
      },
    }
    const renderTree = () => (
      <ArtifactTree
        runId="run-1"
        labId="lab-1"
        runGraph={{ nodes: [{ id: 'train', label: 'train_patchformer' }] }}
        runtimeChildProjections={runtimeChildProjections}
      />
    )
    setArtifacts([childArtifact], { total: 2, hasNextPage: true })
    const { rerender } = render(renderTree())
    const explorer = await screen.findByRole('complementary', { name: 'Artifact files' })
    expect(within(explorer).getByRole('button', { name: /train_patchformer/ }))
      .toHaveTextContent('1 loaded')

    setArtifacts([childArtifact, parentArtifact])
    rerender(renderTree())
    expect(within(explorer).getByRole('button', { name: /train_patchformer/ }))
      .toHaveTextContent('2 items')
    expect(within(explorer).getByText('child.bin')).toBeInTheDocument()
    expect(within(explorer).getByText('parent.bin')).toBeInTheDocument()
  })
})


describe('artifact attempt provenance', () => {
  it('loads later pages to reveal and expand the focused artifact attempt', async () => {
    const succeeded = buildArtifact({ id: 'success-artifact', producer_attempt: { id: 'attempt-2', number: 2, status: 'succeeded' } })
    const failed = buildArtifact({ id: 'failed-artifact', name: 'failed.bin', producer_attempt: { id: 'attempt-1', number: 1, status: 'failed' } })
    setArtifacts([succeeded], { hasNextPage: true })
    const fetchNextPage = mockUseArtifactExplorer.getMockImplementation()!().fetchNextPage
    const { rerender } = render(<ArtifactTree runId="run-1" labId="lab-1" artifactOpenRequest={{ version: 1, runId: "run-1", artifactId: "failed-artifact" }} />)
    await waitFor(() => expect(fetchNextPage).toHaveBeenCalledOnce())
    setArtifacts([succeeded, failed])
    rerender(<ArtifactTree runId="run-1" labId="lab-1" artifactOpenRequest={{ version: 1, runId: "run-1", artifactId: "failed-artifact" }} />)
    await waitFor(() => expect(screen.getByRole('button', { name: /Attempt #1/ })).toHaveAttribute('aria-expanded', 'true'))
    expect(screen.getByRole('button', { name: /^failed.bin application/ })).toBeInTheDocument()
  })

  it('adds attempt folders only for multiple producing attempts and focuses a collapsed attempt', async () => {
    const failed = buildArtifact({ id: 'failed-artifact', name: 'failed.bin', producer_attempt: { id: 'attempt-1', number: 1, status: 'failed' } })
    const succeeded = buildArtifact({ id: 'success-artifact', name: 'success.bin', producer_attempt: { id: 'attempt-2', number: 2, status: 'succeeded' } })
    setArtifacts([succeeded])
    const { rerender } = render(<ArtifactTree runId="run-1" labId="lab-1" />)
    expect(screen.queryByText('Attempt #2')).not.toBeInTheDocument()
    setArtifacts([succeeded, failed])
    rerender(<ArtifactTree runId="run-1" labId="lab-1" />)
    expect(screen.getByText('Attempt #1')).toBeInTheDocument()
    expect(screen.getByText('failed')).toBeInTheDocument()
    expect(screen.queryByRole('button', { name: /^failed.bin application/ })).not.toBeInTheDocument()
    rerender(<ArtifactTree runId="run-1" labId="lab-1" artifactOpenRequest={{ version: 1, runId: "run-1", artifactId: "failed-artifact" }} />)
    await waitFor(() => expect(screen.getByRole('button', { name: /Attempt #1/ })).toHaveAttribute('aria-expanded', 'true'))
  })
})
