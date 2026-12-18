import { SurfaceActivityProvider } from '@/context/SurfaceActivityContext'
import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { act, cleanup, render, screen, waitFor } from '@testing-library/react'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'

import { api } from '@/api/client'
import type {
  ConfigRef,
  DiscoverySource,
  SurfaceDiscoveryResponse,
} from '@athena/contracts/generated/shared-contracts'
import {
  DiscoveryProvider,
  buildDiscoveryView,
  useBindDiscoveryTarget,
  useDiscovery,
} from '@/context/DiscoveryContext'
import type { DiscoveryTarget } from '@/utils/discoveryTargets'

vi.mock('@/api/client', () => ({
  api: {
    get: vi.fn(),
  },
}))

const CONFIG_REF: ConfigRef = {
  search_path: 'configs/blocks',
  config_name: 'train',
  overrides: [],
}

function source(
  attachmentId: string,
  options: {
    active?: boolean
    availability?: string
  } = {},
): DiscoverySource {
  const active = options.active ?? true
  return {
    source_id: `attachment:${attachmentId}`,
    source_kind: 'attachment',
    workspace_id: `workspace:${attachmentId}`,
    workspace_name: attachmentId,
    repo_url: `https://example.test/${attachmentId}.git`,
    attachment_id: attachmentId,
    branch_name: 'main',
    commit_sha: 'a'.repeat(40),
    is_dirty: false,
    availability: options.availability ?? (active ? 'ready' : 'host_unavailable'),
    availability_label: active ? 'ready' : 'host unavailable',
    availability_tone: active ? 'active' : 'muted',
    is_active: active,
    can_edit_config: active,
    sdk_versions: active ? { python: '0.1.0' } : {},
  }
}

function discoveryPayload({
  sources = [],
  errors = [],
}: {
  sources?: DiscoverySource[]
  errors?: SurfaceDiscoveryResponse['errors']
} = {}): SurfaceDiscoveryResponse {
  return {
    sources,
    registry: {
      version: '1',
      language: 'python',
      workspace: '',
      blocks: sources.map((item) => ({
        name: `Block ${item.attachment_id}`,
        block_key: `blocks/train.py:train-${item.attachment_id}`,
        file_path: 'blocks/train.py',
        entrypoint: `train-${item.attachment_id}`,
        inputs: [],
        outputs: [],
        config: CONFIG_REF,
        source_id: item.source_id,
      })),
      workflows: [],
    },
    block_configs: sources.map((item) => ({
      block_key: 'blocks/train.py:train',
      config: { marker: item.attachment_id },
      config_ref: CONFIG_REF,
      source_id: item.source_id,
    })),
    inspectors: sources.map((item) => ({
      name: `inspector-${item.attachment_id}`,
      display_name: `Inspector ${item.attachment_id}`,
      url: '/inspector',
      source_id: item.source_id,
    })),
    errors,
  }
}

function Binder({
  target,
  priority = 0,
}: {
  target: DiscoveryTarget | null
  priority?: number
}) {
  useBindDiscoveryTarget(target, { priority })
  return null
}

function Probe() {
  const discovery = useDiscovery()
  return (
    <div>
      <span data-testid="target">{discovery.target?.kind ?? 'none'}</span>
      <span data-testid="blocks">
        {discovery.blocks.map((block) => block.entrypoint).join(',') || 'none'}
      </span>
      <span data-testid="sources">
        {discovery.sources.map((item) => item.source_id).join(',') || 'none'}
      </span>
      <span data-testid="configs">{discovery.blockConfigEntries.length}</span>
      <span data-testid="inspectors">{discovery.surfaceInspectors.length}</span>
      <span data-testid="errors">
        {discovery.errors.map((issue) => issue.errorCode).join(',') || 'none'}
      </span>
      <span data-testid="load-error">{discovery.loadError ? 'yes' : 'no'}</span>
    </div>
  )
}

function renderDiscovery(target: DiscoveryTarget | null) {
  const queryClient = new QueryClient({
    defaultOptions: {
      queries: { retry: false },
    },
  })
  const view = render(
    <QueryClientProvider client={queryClient}>
      <DiscoveryProvider>
        <Binder target={target} />
        <Probe />
      </DiscoveryProvider>
    </QueryClientProvider>,
  )
  return {
    ...view,
    queryClient,
    rerenderTarget(nextTarget: DiscoveryTarget | null) {
      view.rerender(
        <QueryClientProvider client={queryClient}>
          <DiscoveryProvider>
            <Binder target={nextTarget} />
            <Probe />
          </DiscoveryProvider>
        </QueryClientProvider>,
      )
    },
  }
}

describe('DiscoveryContext', () => {
  beforeEach(() => {
    vi.clearAllMocks()
  })

  afterEach(() => {
    vi.useRealTimers()
    cleanup()
  })

  it('releases hidden surface discovery priority and restores it on return', async () => {
    vi.mocked(api.get).mockResolvedValue(discoveryPayload())
    const client = new QueryClient({ defaultOptions: { queries: { retry: false } } })
    const view = (active: boolean) => (
      <QueryClientProvider client={client}>
        <DiscoveryProvider>
          <Binder target={{ kind: 'attachment', labId: 'lab-1', attachmentId: 'workspace' }} />
          <SurfaceActivityProvider active={active}>
            <Binder priority={1} target={{ kind: 'attachment', labId: 'lab-1', attachmentId: 'inspector' }} />
          </SurfaceActivityProvider>
          <TargetProbe />
        </DiscoveryProvider>
      </QueryClientProvider>
    )
    function TargetProbe() {
      const { target } = useDiscovery()
      return <span data-testid="active-attachment">{target?.kind === 'attachment' ? target.attachmentId : ''}</span>
    }
    const { rerender } = render(view(true))
    await waitFor(() => expect(screen.getByTestId('active-attachment')).toHaveTextContent('inspector'))
    rerender(view(false))
    await waitFor(() => expect(screen.getByTestId('active-attachment')).toHaveTextContent('workspace'))
    rerender(view(true))
    await waitFor(() => expect(screen.getByTestId('active-attachment')).toHaveTextContent('inspector'))
  })

  it('loads direct attachment discovery without polling', async () => {
    vi.useFakeTimers()
    vi.mocked(api.get).mockResolvedValue(discoveryPayload({
      sources: [source('attachment-1')],
    }))

    renderDiscovery({
      kind: 'attachment',
      labId: 'lab-1',
      attachmentId: 'attachment-1',
    })

    await act(async () => {
      await vi.runAllTimersAsync()
    })
    expect(api.get).toHaveBeenCalledWith('/discovery', {
      subject_kind: 'attachment',
      attachment_id: 'attachment-1',
    })
    expect(screen.getByTestId('blocks')).toHaveTextContent('train-attachment-1')

    await act(async () => {
      await vi.advanceTimersByTimeAsync(60_000)
    })
    expect(api.get).toHaveBeenCalledTimes(1)
  })

  it('keeps the last discovery snapshot when a refresh fails', async () => {
    vi.mocked(api.get)
      .mockResolvedValueOnce(discoveryPayload({
        sources: [source('attachment-1')],
      }))
      .mockRejectedValueOnce(new Error('temporary refresh failure'))

    const { queryClient } = renderDiscovery({
      kind: 'attachment',
      labId: 'lab-1',
      attachmentId: 'attachment-1',
    })

    await waitFor(() => {
      expect(screen.getByTestId('blocks')).toHaveTextContent('train-attachment-1')
    })

    await queryClient.invalidateQueries({ queryKey: ['discovery'] })

    await waitFor(() => expect(api.get).toHaveBeenCalledTimes(2))
    expect(screen.getByTestId('blocks')).toHaveTextContent('train-attachment-1')
    expect(screen.getByTestId('errors')).toHaveTextContent('none')
    expect(screen.getByTestId('load-error')).toHaveTextContent('no')
  })

  it('keeps first-load transport failure separate from discovery issues', async () => {
    vi.mocked(api.get).mockRejectedValue(new Error('raw transport failure'))

    renderDiscovery({
      kind: 'attachment',
      labId: 'lab-1',
      attachmentId: 'attachment-1',
    })

    await waitFor(() => {
      expect(screen.getByTestId('load-error')).toHaveTextContent('yes')
    })
    expect(screen.getByTestId('errors')).toHaveTextContent('none')
  })

  it('loads an attachment collection in exact order without collapsing duplicates', async () => {
    vi.mocked(api.get).mockResolvedValue(discoveryPayload({
      sources: [source('attachment-2'), source('attachment-1')],
    }))

    renderDiscovery({
      kind: 'attachment_collection',
      labId: 'lab-1',
      attachmentIds: ['attachment-2', 'attachment-1', 'attachment-2'],
    })

    await waitFor(() => {
      expect(api.get).toHaveBeenCalledWith('/discovery', {
        subject_kind: 'attachment_collection',
        lab_id: 'lab-1',
        attachment_ids: 'attachment-2,attachment-1,attachment-2',
      })
    })
    expect(screen.getByTestId('target')).toHaveTextContent('attachment_collection')
  })

  it('keeps an empty attachment collection explicit and local', async () => {
    renderDiscovery({
      kind: 'attachment_collection',
      labId: 'lab-1',
      attachmentIds: [],
    })

    await waitFor(() => {
      expect(screen.getByTestId('target')).toHaveTextContent('attachment_collection')
    })
    expect(screen.getByTestId('blocks')).toHaveTextContent('none')
    expect(api.get).not.toHaveBeenCalled()
  })

  it('prefers the most recently bound attachment target', async () => {
    vi.mocked(api.get).mockResolvedValue(discoveryPayload())
    const queryClient = new QueryClient({
      defaultOptions: { queries: { retry: false } },
    })

    render(
      <QueryClientProvider client={queryClient}>
        <DiscoveryProvider>
          <Binder target={{
            kind: 'attachment',
            labId: 'lab-1',
            attachmentId: 'attachment-1',
          }} />
          <Binder target={{
            kind: 'attachment_collection',
            labId: 'lab-1',
            attachmentIds: ['attachment-2'],
          }} />
          <Probe />
        </DiscoveryProvider>
      </QueryClientProvider>,
    )

    await waitFor(() => {
      expect(screen.getByTestId('target')).toHaveTextContent('attachment_collection')
    })
    expect(vi.mocked(api.get).mock.calls.at(-1)).toEqual([
      '/discovery',
      {
        subject_kind: 'attachment_collection',
        lab_id: 'lab-1',
        attachment_ids: 'attachment-2',
      },
    ])
  })

  it('keeps a higher-priority overlay target active when a page binder updates', async () => {
    vi.mocked(api.get).mockResolvedValue(discoveryPayload())
    const queryClient = new QueryClient({
      defaultOptions: { queries: { retry: false } },
    })
    const overlayTarget: DiscoveryTarget = {
      kind: 'attachment',
      labId: 'lab-1',
      attachmentId: 'overlay-attachment',
    }
    const renderTree = (pageAttachmentId: string) => (
      <QueryClientProvider client={queryClient}>
        <DiscoveryProvider>
          <Binder target={{
            kind: 'attachment_collection',
            labId: 'lab-1',
            attachmentIds: [pageAttachmentId],
          }} />
          <Binder target={overlayTarget} priority={1} />
          <Probe />
        </DiscoveryProvider>
      </QueryClientProvider>
    )
    const view = render(renderTree('page-attachment-1'))

    await waitFor(() => {
      expect(screen.getByTestId('target')).toHaveTextContent('attachment')
      expect(vi.mocked(api.get).mock.calls.at(-1)).toEqual([
        '/discovery',
        {
          subject_kind: 'attachment',
          attachment_id: 'overlay-attachment',
        },
      ])
    })

    view.rerender(renderTree('page-attachment-2'))

    await waitFor(() => {
      expect(screen.getByTestId('target')).toHaveTextContent('attachment')
      expect(vi.mocked(api.get).mock.calls.at(-1)).toEqual([
        '/discovery',
        {
          subject_kind: 'attachment',
          attachment_id: 'overlay-attachment',
        },
      ])
    })
  })

  it('filters every discovery projection to selected active attachment sources', () => {
    const view = buildDiscoveryView(
      {
        kind: 'attachment_collection',
        labId: 'lab-1',
        attachmentIds: ['attachment-1', 'attachment-2'],
      },
      discoveryPayload({
        sources: [
          source('attachment-1'),
          source('attachment-2', { active: false }),
          source('attachment-3'),
        ],
      }),
    )

    expect(view.sources.map((item) => item.source_id)).toEqual([
      'attachment:attachment-1',
      'attachment:attachment-2',
    ])
    expect(view.blocks.map((block) => block.source_id)).toEqual([
      'attachment:attachment-1',
    ])
    expect(view.blockConfigEntries.map((entry) => entry.source_id)).toEqual([
      'attachment:attachment-1',
    ])
    expect(view.surfaceInspectors.map((item) => item.source_id)).toEqual([
      'attachment:attachment-1',
    ])
  })

  it.each(['ready', 'error'] as const)('preserves an independent %s inspector catalog while Python discovery is pending', (availability) => {
    const selectedSource = {
      ...source('attachment-1', { active: false, availability: 'pending_initialization' }),
      inspector_availability: availability,
    }
    const payload = discoveryPayload({ sources: [selectedSource, source('attachment-2')] })
    const view = buildDiscoveryView(
      { kind: 'attachment', labId: 'lab-1', attachmentId: 'attachment-1' },
      payload,
    )
    expect(view.surfaceInspectors.map((item) => item.source_id)).toEqual(['attachment:attachment-1'])
    expect(view.inspectors).toHaveLength(1)
    expect(view.blocks).toEqual([])
    expect(view.blockConfigEntries).toEqual([])
  })

  it('projects canonical inspector build status into the registry view', () => {
    const selectedSource = source('attachment-1')
    const payload = discoveryPayload({ sources: [selectedSource] })
    payload.inspectors[0] = {
      ...payload.inspectors[0],
      build_status: 'failed',
      build_error: 'missing APP placeholder',
    }

    const view = buildDiscoveryView(
      {
        kind: 'attachment',
        labId: 'lab-1',
        attachmentId: 'attachment-1',
      },
      payload,
    )

    expect(view.surfaceInspectors[0]).toMatchObject({
      build_status: 'failed',
      build_error: 'missing APP placeholder',
    })
    expect(view.inspectors[0]).toMatchObject({
      buildStatus: 'failed',
      buildError: 'missing APP placeholder',
    })
  })

  it('resolves duplicate-repo blocks only through an exact source identity', () => {
    const first = {
      ...source('attachment-1'),
      repo_url: 'https://example.test/shared.git',
    }
    const second = {
      ...source('attachment-2'),
      repo_url: 'https://example.test/shared.git',
    }
    const payload = discoveryPayload({ sources: [first, second] })
    payload.registry.blocks = [first, second].map((item) => ({ block_key: "blocks/train.py:train",
      name: 'Train',
      file_path: 'blocks/train.py',
      entrypoint: 'train',
      inputs: [],
      outputs: [],
      config: CONFIG_REF,
      source_id: item.source_id,
    }))
    const view = buildDiscoveryView(
      {
        kind: 'attachment_collection',
        labId: 'lab-1',
        attachmentIds: ['attachment-1', 'attachment-2'],
      },
      payload,
    )
    const node = { block_key: "blocks/train.py:train",
      entrypoint: 'train',
      file_path: 'blocks/train.py',
      code_ref: { repo_url: 'https://example.test/shared.git' },
    }

    expect(view.resolveBlockMatches(node).map((block) => block.source_id)).toEqual([
      first.source_id,
      second.source_id,
    ])
    expect(view.resolveBlockForNode(node)).toBeNull()
    expect(view.resolveBlockForNode(node, second.source_id)?.source_id).toBe(second.source_id)
  })

  it('resolves external call metadata through its authored branch across the discovery view', () => {
    const root = source('workflow-repo')
    const external = { ...source('shared-blocks'), branch_name: 'experiment/posterior' }
    const payload = discoveryPayload({ sources: [root, external] })
    const view = buildDiscoveryView({
      kind: 'attachment_collection', labId: 'lab-1', attachmentIds: ['workflow-repo', 'shared-blocks'],
    }, payload)
    const node = { block_key: "blocks/train.py:train-shared-blocks",
      entrypoint: 'train-shared-blocks',
      file_path: 'blocks/train.py',
      code_ref: null,
      authored_code_selector: { repo_url: external.repo_url!, branch_name: external.branch_name },
    }
    expect(view.resolveBlockForNode(node, root.source_id)?.source_id).toBe(external.source_id)
    expect(view.resolveBlockMatches(node).map(block => block.source_id)).toEqual([external.source_id])
    expect(view.resolveBlockForNode({
      ...node, authored_code_selector: { ...node.authored_code_selector, branch_name: 'wrong' },
    }, root.source_id)).toBeNull()
  })

  it('resolves config only by exact attachment source, block key, and config ref', () => {
    const selectedSource = source('attachment-1')
    const view = buildDiscoveryView(
      {
        kind: 'attachment',
        labId: 'lab-1',
        attachmentId: 'attachment-1',
      },
      discoveryPayload({ sources: [selectedSource] }),
    )

    expect(view.resolveBlockConfigEntry(
      'blocks/train.py:train',
      selectedSource.source_id,
      CONFIG_REF,
    )?.config).toEqual({ marker: 'attachment-1' })
    expect(view.resolveBlockConfigEntry(
      'blocks/train.py:train',
      'attachment:other',
      CONFIG_REF,
    )).toBeNull()
    expect(view.resolveBlockConfigEntry(
      'blocks/train.py:train',
      selectedSource.source_id,
      { ...CONFIG_REF, config_name: 'other' },
    )).toBeNull()
  })

  it('keeps recoverable attachment discovery issues', async () => {
    vi.mocked(api.get).mockResolvedValue(discoveryPayload({
      sources: [source('attachment-1')],
      errors: [{
        stage: 'scan',
        severity: 'warning',
        message: 'Interpreter missing',
        error_code: 'interpreter_missing',
        hint: 'Configure the attachment interpreter.',
        recoverable: true,
        source_id: 'attachment:attachment-1',
      }],
    }))
    renderDiscovery({
      kind: 'attachment',
      labId: 'lab-1',
      attachmentId: 'attachment-1',
    })

    await waitFor(() => {
      expect(screen.getByTestId('errors')).toHaveTextContent('interpreter_missing')
    })
  })

  it('drops the old target without turning the new target read failure into discovery data', async () => {
    vi.mocked(api.get)
      .mockResolvedValueOnce(discoveryPayload({
        sources: [source('attachment-1')],
      }))
      .mockRejectedValueOnce(Object.assign(new Error('refresh failed'), {
        data: {
          detail: {
            error_code: 'attachment_unavailable',
            message: 'Attachment is unavailable.',
          },
        },
      }))

    const view = renderDiscovery({
      kind: 'attachment',
      labId: 'lab-1',
      attachmentId: 'attachment-1',
    })
    await waitFor(() => {
      expect(screen.getByTestId('blocks')).toHaveTextContent('train-attachment-1')
    })

    view.rerenderTarget({
      kind: 'attachment',
      labId: 'lab-1',
      attachmentId: 'attachment-2',
    })

    await waitFor(() => expect(screen.getByTestId('load-error')).toHaveTextContent('yes'))
    expect(screen.getByTestId('errors')).toHaveTextContent('none')
    expect(screen.getByTestId('blocks')).toHaveTextContent('none')
    expect(screen.getByTestId('sources')).toHaveTextContent('none')
  })
})
