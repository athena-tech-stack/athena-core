import { defaultExecutionPolicies } from '@/test/runPolicies'
import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { act, renderHook, waitFor } from '@testing-library/react'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'

import type { DiscoveryView } from '@/context/DiscoveryContext'
import { api, ApiError } from '@/api/client'
import { usePreviewRun as useRunPreviewQuery } from '@/api/hooks/runs'
import type { RunPreview, SessionAttachmentSummary, SessionSummary } from '@/types'
import type { WorkflowInputSpec } from '@athena/contracts/generated/shared-contracts'
import { jsonWorkflowInputDraft } from '@/utils/workflowInputs'
import { MemoryRouter, useSearchParams } from 'react-router-dom'
import { useLabPageSurfaceState } from '../useLabPageSurfaceState'
import { useLabWorkflowRunState } from '../useLabWorkflowRunState'

const {
  mockUsePrepareAndStartRun,
  mockUsePreviewRun,
  mockUseSessionAttachments,
  mockUseBindDiscoveryTarget,
  mockUseDiscovery,
} = vi.hoisted(() => ({
  mockUsePrepareAndStartRun: vi.fn(),
  mockUsePreviewRun: vi.fn(),
  mockUseSessionAttachments: vi.fn(),
  mockUseBindDiscoveryTarget: vi.fn(),
  mockUseDiscovery: vi.fn(),
}))

vi.mock('@/api/hooks', () => ({
  usePrepareAndStartRun: mockUsePrepareAndStartRun,
  usePreviewRun: mockUsePreviewRun,
  useSessionAttachments: mockUseSessionAttachments,
}))

vi.mock('@/context/DiscoveryContext', () => ({
  useBindDiscoveryTarget: mockUseBindDiscoveryTarget,
  useDiscovery: mockUseDiscovery,
}))

vi.mock('@/components/dag/inputsNodeData', () => ({
  buildSyntheticInputs: vi.fn(() => []),
  buildSyntheticOutputs: vi.fn(() => []),
}))

function deferred<T>() {
  let resolve!: (value: T) => void
  let reject!: (error: Error) => void
  const promise = new Promise<T>((accept, fail) => {
    resolve = accept
    reject = fail
  })
  return { promise, resolve, reject }
}

function session(
  id = 'session-1',
  overrides: Partial<SessionSummary> = {},
): SessionSummary {
  return {
    id,
    title: 'Session',
    created_by_user_id: 'user-1',
    status: 'idle',
    authoring_compute_pool_id: null,
    authoring_pool_version: 0,
    pending_directive_count: 0,
    open_transcript_id: null,
    active_runtime: null,
    created_at: '2026-07-25T00:00:00Z',
    last_activity: '2026-07-25T00:00:00Z',
    ...overrides,
  } as SessionSummary
}

function attachment(id: string, position: number): SessionAttachmentSummary {
  return {
    attachment_id: id,
    position,
    version: 1,
    workspace_id: 'workspace-1',
    workspace_name: 'Repo',
    repo_url: 'https://github.com/test/repo.git',
    branch_name: 'main',
    commit_sha: 'abc123',
    is_dirty: false,
    availability: 'ready',
    availability_label: 'ready',
    availability_tone: 'active',
    can_edit_config: true,
    sdk_versions: { python: '0.1.0' },
  } as SessionAttachmentSummary
}

function discoveryView(inputs: WorkflowInputSpec[] = []): DiscoveryView {
  const attachmentId = 'attachment-1'
  const sourceId = `attachment:${attachmentId}`
  return {
    sources: [{
      source_id: sourceId,
      source_kind: 'attachment',
      workspace_id: 'workspace-1',
      workspace_name: 'Repo',
      repo_url: 'https://github.com/test/repo.git',
      attachment_id: attachmentId,
      branch_name: 'main',
      commit_sha: 'abc123',
      is_dirty: false,
      availability: 'ready',
      availability_label: 'ready',
      availability_tone: 'active',
      is_active: true,
      can_edit_config: true,
      sdk_versions: { python: '0.1.0' },
    }],
    blocks: [],
    workflows: [{
      source_id: sourceId,
      workflow_key: 'workflows/demo.py:run',
      name: 'Demo Run',
      graph: {
        interface_inputs: inputs,
        interface_outputs: [],
        nodes: [{ block_key: "workflows/demo.py:demo.block",
          id: 'node-1',
          label: 'node-1',
          entrypoint: 'demo.block',
          file_path: 'workflows/demo.py',
          code_ref: {
            repo_url: 'https://github.com/test/repo.git',
          },
          role: 'leaf',
          kind: 'call',
        }],
        edges: [],
      },
      spec: {
        interface: {
          inputs,
        },
      },
    }] as DiscoveryView['workflows'],
    blockConfigs: {},
    blockConfigEntries: [],
    inspectors: [],
    surfaceInspectors: [],
    errors: [],
    isLoading: false,
    target: {
      kind: 'attachment_collection',
      labId: 'lab-1',
      attachmentIds: [attachmentId],
    },
    resolveBlockForNode: () => null,
    resolveBlockMatches: () => [],
    resolveBlockConfigEntry: () => null,
  }
}

function runPreview(overrides: Partial<RunPreview> = {}): RunPreview {
  return {
    execution_plan_preview: {
      payload: {
        workflow_spec: {
          interface: { inputs: [], outputs: [] },
          ir: { nodes: [], outputs: {} },
        },
        input_values: {},
        root_code_ref: {
          repo_url: 'https://github.com/test/repo.git',
          commit_sha: 'abc123',
        },
        execution_policies: defaultExecutionPolicies,
        execution: {},
      },
    },
    nodes: [],
    readiness: {
      issues: [],
    },
    pinning: {
      create_allowed: true,
      reason_code: 'pinned',
      message: null,
    },
    compile_source: {
      kind: 'live_refresh',
      source_id: 'attachment:attachment-1',
      repo_url: 'https://github.com/test/repo.git',
      commit_sha: 'abc123',
      source_kind: 'attachment',
      branch_name: 'main',
      availability: 'ready',
      workspace_id: 'workspace-1',
      attachment_id: 'attachment-1',
    },
    preparation: {
      requires_publish: false,
      blocked_reason: null,
      action_label: 'Run',
      description: 'Review the run requirements before starting the run.',
      tooltip: 'Run pipeline',
      repo_rows: [{
        key: 'attachment:attachment-1:abc123',
        repo_url: 'https://github.com/test/repo.git',
        branch_name: 'main',
        commit_sha: 'abc123',
        is_dirty: false,
      }],
    },
    warnings: [],
    ...overrides,
  }
}

function renderState(options: {
  activeSession?: SessionSummary | null
  activeTranscriptId?: string | null
  sessionsLoading?: boolean
  openRunView?: ReturnType<typeof vi.fn>
  queryClient?: QueryClient
} = {}) {
  const openRunView = options.openRunView ?? vi.fn()
  return {
    ...renderHook(() => useLabWorkflowRunState({
      labId: 'lab-1',
      sessionsLoading: options.sessionsLoading ?? false,
      activeSession: options.activeSession === undefined ? session() : options.activeSession,
      activeTranscriptId: options.activeTranscriptId === undefined
        ? 'transcript-1'
        : options.activeTranscriptId,
      beginRunNavigation: () => openRunView,
    }), {
      wrapper: ({ children }) => options.queryClient
        ? <QueryClientProvider client={options.queryClient}>{children}</QueryClientProvider>
        : children,
    }),
    openRunView,
  }
}

describe('useLabWorkflowRunState', () => {
  afterEach(() => vi.restoreAllMocks())

  beforeEach(() => {
    vi.clearAllMocks()
    mockUseSessionAttachments.mockReturnValue({
      data: [attachment('attachment-1', 0)],
      isLoading: false,
      error: null,
      refetch: vi.fn(),
    })
    mockUsePrepareAndStartRun.mockReturnValue({
      mutateAsync: vi.fn().mockResolvedValue({ id: 'run-1' }),
    })
    mockUsePreviewRun.mockReturnValue({
      data: runPreview(),
      error: null,
      isLoading: false,
      fetchStatus: 'idle',
      refetch: vi.fn(),
    })
    mockUseDiscovery.mockReturnValue(discoveryView())
  })

  it('does not project a failed attachment read as an empty discovery surface', () => {
    const refetch = vi.fn()
    mockUseSessionAttachments.mockReturnValue({
      data: undefined,
      isLoading: false,
      error: new Error('transport failed'),
      refetch,
    })

    const { result } = renderState()

    expect(result.current.sessionAttachments).toEqual([])
    expect(result.current.sessionAttachmentsLoading).toBe(false)
    expect(result.current.sessionAttachmentsUnavailable).toBe(true)
    expect(result.current.refetchSessionAttachments).toBe(refetch)
    expect(mockUseBindDiscoveryTarget).toHaveBeenLastCalledWith(null)
  })

  it('keeps cached attachments authoritative when their refresh fails', () => {
    const cachedAttachment = attachment('attachment-1', 0)
    mockUseSessionAttachments.mockReturnValue({
      data: [cachedAttachment],
      isLoading: false,
      error: new Error('transport failed'),
      refetch: vi.fn(),
    })

    const { result } = renderState()

    expect(result.current.sessionAttachments).toEqual([cachedAttachment])
    expect(result.current.sessionAttachmentsUnavailable).toBe(false)
    expect(mockUseBindDiscoveryTarget).toHaveBeenLastCalledWith({
      kind: 'attachment_collection',
      labId: 'lab-1',
      attachmentIds: ['attachment-1'],
    })
  })

  it('binds the selected session ordered attachment list without sorting or deduping', () => {
    mockUseSessionAttachments.mockReturnValue({
      data: [
        attachment('attachment-2', 0),
        attachment('attachment-1', 1),
        attachment('attachment-2', 2),
      ],
      isLoading: false,
    })

    renderState()

    expect(mockUseSessionAttachments).toHaveBeenCalledWith('lab-1', 'session-1', {
      enabled: true,
    })
    expect(mockUseBindDiscoveryTarget).toHaveBeenLastCalledWith({
      kind: 'attachment_collection',
      labId: 'lab-1',
      attachmentIds: ['attachment-2', 'attachment-1', 'attachment-2'],
    })
  })

  it('binds no discovery surface and blocks launching when no session is selected', () => {
    const { result } = renderState({ activeSession: null })

    expect(mockUseSessionAttachments).toHaveBeenCalledWith('lab-1', null, {
      enabled: false,
    })
    expect(mockUseBindDiscoveryTarget).toHaveBeenLastCalledWith(null)
    expect(result.current.staticRunDisabledReason).toBe('Create or select a session')
  })

  it('waits for the first selected-session attachment snapshot before binding discovery', () => {
    mockUseSessionAttachments.mockReturnValue({
      data: undefined,
      isLoading: true,
      error: null,
      refetch: vi.fn(),
    })

    renderState()

    expect(mockUseBindDiscoveryTarget).toHaveBeenLastCalledWith(null)
  })

  it.each(['stay', 'tab', 'session', 'target'] as const)(
    'finishes launch without overriding a newer navigation (%s)', async (change) => {
      const pending = deferred<{ id: string }>()
      mockUsePrepareAndStartRun.mockReturnValue({ mutateAsync: vi.fn(() => pending.promise) })
      const { result } = renderHook(() => {
        const [params] = useSearchParams()
        const sessions = [session(), { ...session(), id: 'session-2' }]
        const surface = useLabPageSurfaceState({
          labId: 'lab-1', sessions,
          requestedSession: sessions.find(session => session.id === params.get('sessionId')) ?? null,
          sessionsLoading: false, showAgent: false, openAgentPanel: vi.fn(), closeAgentPanel: vi.fn(),
        })
        const launch = useLabWorkflowRunState({
          labId: 'lab-1', sessionsLoading: false, activeSession: surface.activeSession,
          activeTranscriptId: 'transcript-1', beginRunNavigation: surface.beginRunNavigation,
        })
        return { surface, launch }
      }, { wrapper: ({ children }) => <MemoryRouter initialEntries={['/?sessionId=session-1&tab=workspace']}>{children}</MemoryRouter> })
      await waitFor(() => expect(result.current.launch.activeWorkflow).not.toBeNull())
      act(() => { void result.current.launch.handleRunPipeline() })
      let completion!: Promise<void>
      act(() => { completion = result.current.launch.executeRun() })
      act(() => {
        if (change === 'tab') result.current.surface.setActiveTab('compute')
        if (change === 'session') result.current.surface.handleSelectSessionSurface('session-2')
        if (change === 'target') result.current.surface.openRunView('chosen-run')
      })
      await act(async () => { pending.resolve({ id: 'launched-run' }); await completion })
      expect(result.current.launch.runPreparationStatus).toBeNull()
      expect(result.current.launch.isRunningPipeline).toBe(false)
      if (change === 'stay') {
        expect(result.current.surface.activeTab).toBe('runsView')
        expect(result.current.surface.activeRunsViewRunId).toBe('launched-run')
      } else if (change === 'target') {
        expect(result.current.surface.activeRunsViewRunId).toBe('chosen-run')
      } else {
        expect(result.current.surface.activeTab).toBe(change === 'tab' ? 'compute' : 'workspace')
        expect(result.current.surface.activeRunsViewRunId).not.toBe('launched-run')
      }
    },
  )

  it('keeps preparation open until the session-scoped run starts', async () => {
    const pending = deferred<{ id: string }>()
    const mutateAsync = vi.fn(() => pending.promise)
    mockUsePrepareAndStartRun.mockReturnValue({
      mutateAsync,
    })
    const { result, openRunView } = renderState()

    await waitFor(() => {
      expect(result.current.activeWorkflow).not.toBeNull()
    })
    act(() => {
      void result.current.handleRunPipeline()
    })
    expect(result.current.runPreparationStatus).toBe('idle')

    let executePromise!: Promise<void>
    expect(result.current.uploadCodeBundle).toBe(false)
    act(() => result.current.setUploadCodeBundle(true))
    act(() => {
      result.current.setRunPreparationStatus('preparing')
      executePromise = result.current.executeRun()
    })
    expect(result.current.runPreparationBusyLabel).toBe('Preparing run...')
    expect(openRunView).not.toHaveBeenCalled()

    await act(async () => {
      pending.resolve({ id: 'run-123' })
      await executePromise
    })
    expect(result.current.runPreparationStatus).toBeNull()
    expect(mutateAsync).toHaveBeenCalledWith(expect.objectContaining({
      idempotency_key: expect.any(String),
      launch_transcript_id: 'transcript-1',
      upload_code_bundle: true,
    }))
    expect(result.current.uploadCodeBundle).toBe(false)
    expect(openRunView).toHaveBeenCalledWith('run-123', {
      sessionId: 'session-1',
    })
  })

  it.each([
    new TypeError('response lost'),
    new ApiError(504, 'Gateway Timeout', {
      failure: {
        kind: 'unavailable', code: 'command_outcome_unknown', message: 'Outcome unknown',
        retryable: false, certainty: 'unknown',
      },
    }),
    new ApiError(502, 'Bad Gateway', null),
    new ApiError(409, 'Conflict', { failure: { message: 'Incomplete failure' } }),
  ])('retains one intent key after %s without automatically retrying', async (error) => {
    const mutateAsync = vi.fn()
      .mockRejectedValueOnce(error)
      .mockResolvedValueOnce({ id: 'run-1' })
      .mockResolvedValueOnce({ id: 'run-2' })
    mockUsePrepareAndStartRun.mockReturnValue({ mutateAsync })
    const { result } = renderState()
    await waitFor(() => expect(result.current.activeWorkflow).not.toBeNull())

    await act(async () => {
      await result.current.executeRun()
    })
    const firstKey = mutateAsync.mock.calls[0]?.[0].idempotency_key
    expect(mutateAsync).toHaveBeenCalledTimes(1)

    await act(async () => {
      await result.current.executeRun()
    })
    expect(mutateAsync.mock.calls[1]?.[0].idempotency_key).toBe(firstKey)

    await act(async () => {
      await result.current.executeRun()
    })
    expect(mutateAsync.mock.calls[2]?.[0].idempotency_key).not.toBe(firstKey)
  })

  it('rotates the intent key after a definitive application rejection', async () => {
    const mutateAsync = vi.fn()
      .mockRejectedValueOnce(new ApiError(400, 'Bad Request', {
        failure: {
          kind: 'invalid_argument',
          code: 'invalid_run',
          message: 'Run is invalid',
          retryable: false,
          certainty: 'known',
        },
      }))
      .mockResolvedValueOnce({ id: 'run-1' })
    mockUsePrepareAndStartRun.mockReturnValue({ mutateAsync })
    const { result } = renderState()
    await waitFor(() => expect(result.current.activeWorkflow).not.toBeNull())

    await act(async () => {
      await result.current.executeRun()
      await result.current.executeRun()
    })

    expect(mutateAsync.mock.calls[1]?.[0].idempotency_key)
      .not.toBe(mutateAsync.mock.calls[0]?.[0].idempotency_key)
  })

  it('falls back to the session open transcript when the agent route is not selected', async () => {
    const mutateAsync = vi.fn().mockResolvedValue({ id: 'run-1' })
    mockUsePrepareAndStartRun.mockReturnValue({ mutateAsync })
    const { result } = renderState({
      activeSession: session('session-1', { open_transcript_id: 'open-transcript-1' }),
      activeTranscriptId: null,
    })
    await waitFor(() => {
      expect(result.current.activeWorkflow).not.toBeNull()
    })

    await act(async () => {
      await result.current.executeRun()
    })

    expect(mutateAsync).toHaveBeenCalledWith(expect.objectContaining({
      launch_transcript_id: 'open-transcript-1',
    }))
  })

  it('launches a new session without manufacturing a transcript', async () => {
    const mutateAsync = vi.fn().mockResolvedValue({ id: 'run-1' })
    mockUsePrepareAndStartRun.mockReturnValue({ mutateAsync })
    const { result } = renderState({ activeTranscriptId: null })
    await waitFor(() => {
      expect(result.current.activeWorkflow).not.toBeNull()
    })

    await act(async () => {
      await result.current.executeRun()
    })

    expect(mutateAsync).toHaveBeenCalledWith(expect.not.objectContaining({
      launch_transcript_id: expect.anything(),
    }))
  })

  it('omits the default profile selection and includes explicit selections in previews', async () => {
    const { result } = renderState()
    await waitFor(() => {
      expect(result.current.activeWorkflow).not.toBeNull()
    })

    expect(mockUsePreviewRun).toHaveBeenLastCalledWith(expect.objectContaining({
      workflow: {
        source_id: 'attachment:attachment-1',
        workflow_key: 'workflows/demo.py:run',
      },
    }), { enabled: false })
    expect(mockUsePreviewRun.mock.calls.at(-1)?.[0]).not.toHaveProperty('run_profile')

    await act(async () => {
      await result.current.handleRunPipeline()
    })
    expect(mockUsePreviewRun).toHaveBeenLastCalledWith(expect.anything(), { enabled: true })

    act(() => {
      result.current.setSelectedRunProfile({
        source: 'saved',
        profile_id: 'profile-1',
      })
    })
    await waitFor(() => {
      expect(mockUsePreviewRun).toHaveBeenLastCalledWith(expect.objectContaining({
        run_profile: {
          source: 'saved',
          profile_id: 'profile-1',
        },
      }), { enabled: true })
    })
  })

  it('displays but does not submit an untouched canonical workflow default', async () => {
    mockUseDiscovery.mockReturnValue(discoveryView([{
      name: 'n_circles',
      type: 'control_value',
      required: false,
      default: { kind: 'integer', decimal: '26' },
      json_schema: { type: 'integer' },
    }]))
    const mutateAsync = vi.fn().mockResolvedValue({ id: 'run-1' })
    mockUsePrepareAndStartRun.mockReturnValue({ mutateAsync })
    const { result } = renderState()

    await waitFor(() => {
      expect(result.current.workflowInputValues.n_circles?.text).toBe('26')
    })
    expect(result.current.workflowInputsValid).toBe(true)
    expect(mockUsePreviewRun).toHaveBeenLastCalledWith(
      expect.objectContaining({ inputs: {} }),
      { enabled: false },
    )

    await act(async () => {
      await result.current.handleRunPipeline()
    })
    expect(mockUsePreviewRun).toHaveBeenLastCalledWith(
      expect.objectContaining({ inputs: {} }),
      { enabled: true },
    )

    await act(async () => {
      await result.current.executeRun()
    })
    expect(mutateAsync).toHaveBeenCalledWith(expect.objectContaining({ inputs: {} }))
  })

  it('submits an edited exact integer as a canonical RuntimeInput', async () => {
    mockUseDiscovery.mockReturnValue(discoveryView([{
      name: 'seed',
      type: 'control_value',
      required: true,
      json_schema: { anyOf: [{ type: 'integer' }, { type: 'null' }] },
    }]))
    const mutateAsync = vi.fn().mockResolvedValue({ id: 'run-1' })
    mockUsePrepareAndStartRun.mockReturnValue({ mutateAsync })
    const { result } = renderState()
    await waitFor(() => expect(result.current.activeWorkflow).not.toBeNull())

    expect(result.current.workflowInputsValid).toBe(false)
    expect(mockUsePreviewRun).toHaveBeenLastCalledWith(
      expect.anything(),
      { enabled: false },
    )
    await act(async () => {
      await result.current.handleRunPipeline()
    })
    expect(result.current.runPreparationStatus).toBe('idle')
    expect(mockUsePreviewRun.mock.results.at(-1)?.value.refetch).not.toHaveBeenCalled()

    act(() => {
      result.current.setWorkflowInputValue(
        'seed',
        jsonWorkflowInputDraft('9007199254740993123456789'),
      )
    })
    await waitFor(() => expect(result.current.workflowInputsValid).toBe(true))
    expect(mockUsePreviewRun).toHaveBeenLastCalledWith(
      expect.objectContaining({
        inputs: {
          seed: expect.objectContaining({
            source: {
              case: 'newValue',
              value: expect.objectContaining({
                kind: {
                  case: 'integerDecimal',
                  value: '9007199254740993123456789',
                },
              }),
            },
          }),
        },
      }),
      { enabled: true },
    )

    await act(async () => {
      await result.current.executeRun()
    })
    expect(mutateAsync).toHaveBeenCalledWith(expect.objectContaining({
      inputs: {
        seed: expect.objectContaining({
          source: expect.objectContaining({ case: 'newValue' }),
        }),
      },
    }))
  })

  it('does not expose preview warnings in run preparation UI state', async () => {
    mockUsePreviewRun.mockReturnValue({
      data: runPreview({ warnings: ['Inspector build failed for metrics'] }),
      error: null,
      isLoading: false,
      fetchStatus: 'idle',
      refetch: vi.fn(),
    })
    const { result } = renderState()
    await waitFor(() => {
      expect(result.current.activeWorkflow).not.toBeNull()
    })
    act(() => {
      void result.current.handleRunPipeline()
    })
    expect(result.current.runPreparationInlineError).toBeNull()
  })

  it('keeps the dialog accessible after a failed check and retries on each opening', async () => {
    const refetch = vi.fn()
    const query = {
      data: undefined as RunPreview | undefined,
      error: new Error('Could not resolve the run source.') as Error | null,
      isLoading: false,
      fetchStatus: 'idle',
      refetch,
    }
    refetch.mockImplementation(() => {
      query.fetchStatus = 'fetching'
    })
    mockUsePreviewRun.mockReturnValue(query)

    const { result, rerender } = renderState()
    await waitFor(() => expect(result.current.activeWorkflow).not.toBeNull())

    expect(result.current.runPreparationInlineError).toBeNull()
    expect(result.current.actionRunDisabledReason).toBeUndefined()
    expect(result.current.runPreparationReady).toBe(false)
    expect(result.current.dagSpec.nodes).toHaveLength(1)

    await act(async () => {
      await result.current.handleRunPipeline()
    })
    expect(refetch).toHaveBeenCalledOnce()
    expect(refetch).toHaveBeenLastCalledWith({ cancelRefetch: false })
    expect(result.current.runPreparationStatus).toBe('idle')
    expect(result.current.runPreparationReady).toBe(false)
    expect(result.current.runPreparationInlineError).toBeNull()

    query.fetchStatus = 'idle'
    rerender()
    expect(result.current.runPreparationInlineError).toBe('Could not resolve the run source.')
    expect(result.current.runPreparationReady).toBe(false)

    act(() => result.current.setRunPreparationStatus(null))
    expect(result.current.runPreparationStatus).toBeNull()
    act(() => result.current.resetRunPreparationDialog())
    await act(async () => {
      await result.current.handleRunPipeline()
    })
    expect(refetch).toHaveBeenCalledTimes(2)
    expect(result.current.runPreparationInlineError).toBeNull()
    expect(result.current.runPreparationReady).toBe(false)

    query.data = runPreview()
    query.error = null
    query.fetchStatus = 'idle'
    rerender()
    expect(result.current.runPreparationReady).toBe(true)
    expect(result.current.runPreparationStatus).toBe('idle')
  })

  it('blocks launch when a modal-scoped preview refresh fails', async () => {
    const cachedPreview = runPreview()
    mockUsePreviewRun.mockReturnValue({
      data: cachedPreview,
      error: new Error('raw preview refresh failure'),
      isLoading: false,
      fetchStatus: 'idle',
      refetch: vi.fn(),
    })

    const { result } = renderState()
    await waitFor(() => expect(result.current.activeWorkflow).not.toBeNull())

    expect(result.current.actionRunDisabledReason).toBeUndefined()
    expect(result.current.runPreparationReady).toBe(false)
    await act(async () => {
      await result.current.handleRunPipeline()
    })
    expect(result.current.runPreparationInlineError).toBe('raw preview refresh failure')
  })

  it('keeps Run ready during background checks, but waits for a fresh check on reopening', async () => {
    const queryClient = new QueryClient({ defaultOptions: { queries: { retry: false } } })
    const opening = deferred<RunPreview>()
    const refresh = deferred<RunPreview>()
    const reopening = deferred<RunPreview>()
    const post = vi.spyOn(api, 'post')
      .mockReturnValueOnce(opening.promise)
      .mockReturnValueOnce(refresh.promise)
      .mockReturnValueOnce(reopening.promise)
    mockUsePreviewRun.mockImplementation(useRunPreviewQuery)
    const { result, unmount } = renderState({ queryClient })

    act(() => { void result.current.handleRunPipeline() })
    expect(post).toHaveBeenCalledTimes(1)
    expect(result.current.runPreparationReady).toBe(false)
    await act(async () => opening.resolve(runPreview()))
    await waitFor(() => expect(result.current.runPreparationReady).toBe(true))

    act(() => { void queryClient.invalidateQueries({ queryKey: ['runs', 'preview'] }) })
    await waitFor(() => expect(queryClient.isFetching()).toBe(1))
    expect(result.current.runPreparationReady).toBe(true)
    expect(result.current.runPreparationActionLabel).toBe('Run')
    await act(async () => refresh.resolve(runPreview()))
    await waitFor(() => expect(queryClient.isFetching()).toBe(0))
    expect(result.current.runPreparationReady).toBe(true)

    act(() => result.current.setRunPreparationStatus(null))
    act(() => result.current.resetRunPreparationDialog())
    act(() => { void result.current.handleRunPipeline() })
    expect(post).toHaveBeenCalledTimes(3)
    expect(result.current.runPreparationReady).toBe(false)
    await act(async () => reopening.resolve(runPreview()))
    await waitFor(() => expect(result.current.runPreparationReady).toBe(true))

    unmount()
    queryClient.clear()
  })

  it('keeps a failed source check visible through repeated refreshes until it recovers', async () => {
    const queryClient = new QueryClient({ defaultOptions: { queries: { retry: false } } })
    const sourceError = new Error('Workflow source changed from published commit during discovery')
    const post = vi.spyOn(api, 'post').mockRejectedValueOnce(sourceError)
    mockUsePreviewRun.mockImplementation(useRunPreviewQuery)
    const { result, unmount } = renderState({ queryClient })

    act(() => { void result.current.handleRunPipeline() })
    await waitFor(() => expect(result.current.runPreparationInlineError).toBe(sourceError.message))

    for (let attempt = 0; attempt < 2; attempt += 1) {
      const refresh = deferred<RunPreview>()
      post.mockReturnValueOnce(refresh.promise)
      act(() => { void queryClient.invalidateQueries({ queryKey: ['runs', 'preview'] }) })
      await waitFor(() => expect(queryClient.isFetching()).toBe(1))
      expect(result.current.runPreparationInlineError).toBe(sourceError.message)
      expect(result.current.runPreparationReady).toBe(false)
      await act(async () => refresh.reject(sourceError))
      await waitFor(() => expect(queryClient.isFetching()).toBe(0))
      expect(result.current.runPreparationInlineError).toBe(sourceError.message)
    }

    const recovery = deferred<RunPreview>()
    post.mockReturnValueOnce(recovery.promise)
    act(() => { void queryClient.invalidateQueries({ queryKey: ['runs', 'preview'] }) })
    await waitFor(() => expect(queryClient.isFetching()).toBe(1))
    expect(result.current.runPreparationInlineError).toBe(sourceError.message)
    await act(async () => recovery.resolve(runPreview()))
    await waitFor(() => expect(result.current.runPreparationReady).toBe(true))
    expect(result.current.runPreparationInlineError).toBeNull()

    unmount()
    queryClient.clear()
  })

  it.each(['input', 'profile', 'workflow'] as const)(
    'requires the new preview after a %s change and ignores an older in-flight check',
    async (change) => {
      const queryClient = new QueryClient({ defaultOptions: { queries: { retry: false } } })
      const oldCheck = deferred<RunPreview>()
      const newCheck = deferred<RunPreview>()
      const post = vi.spyOn(api, 'post')
        .mockResolvedValueOnce(runPreview())
        .mockReturnValueOnce(oldCheck.promise)
        .mockReturnValueOnce(newCheck.promise)
      const inputs: WorkflowInputSpec[] = [{
        name: 'updates',
        type: 'control_value',
        required: false,
        default: { kind: 'integer', decimal: '8000' },
        json_schema: { type: 'integer' },
      }]
      mockUseDiscovery.mockReturnValue(discoveryView(inputs))
      mockUsePreviewRun.mockImplementation(useRunPreviewQuery)
      const { result, rerender, unmount } = renderState({ queryClient })

      act(() => { void result.current.handleRunPipeline() })
      await waitFor(() => expect(result.current.runPreparationReady).toBe(true))
      act(() => { void queryClient.invalidateQueries({ queryKey: ['runs', 'preview'] }) })

      act(() => {
        if (change === 'input') {
          result.current.setWorkflowInputValue('updates', jsonWorkflowInputDraft('9000'))
        } else if (change === 'profile') {
          result.current.setSelectedRunProfile({ source: 'saved', profile_id: 'profile-1' })
        } else {
          const nextDiscovery = discoveryView(inputs)
          nextDiscovery.workflows[0].workflow_key = 'workflows/other.py:run'
          mockUseDiscovery.mockReturnValue(nextDiscovery)
          rerender()
        }
      })
      await waitFor(() => expect(post).toHaveBeenCalledTimes(3))
      expect(result.current.runPreparationReady).toBe(false)
      expect(result.current.runPreparationInlineError).toBeNull()

      await act(async () => oldCheck.reject(new Error('Old source check failed')))
      await waitFor(() => expect(queryClient.isFetching()).toBe(1))
      expect(result.current.runPreparationReady).toBe(false)
      expect(result.current.runPreparationInlineError).toBeNull()

      await act(async () => newCheck.resolve(runPreview()))
      await waitFor(() => expect(result.current.runPreparationReady).toBe(true))
      expect(result.current.workflowInputValues.updates.text).toBe(change === 'input' ? '9000' : '8000')

      unmount()
      queryClient.clear()
    },
  )

  it.each(['fetching', 'paused'])('blocks launch while the check requested on opening is %s', async (fetchStatus) => {
    const refetch = vi.fn()
    const query = {
      data: runPreview(),
      error: null,
      isLoading: false,
      fetchStatus: 'idle',
      refetch,
    }
    refetch.mockImplementation(() => {
      query.fetchStatus = fetchStatus
    })
    mockUsePreviewRun.mockReturnValue(query)
    const { result, rerender } = renderState()
    await waitFor(() => expect(result.current.activeWorkflow).not.toBeNull())
    expect(result.current.runPreparationReady).toBe(false)

    await act(async () => {
      await result.current.handleRunPipeline()
    })
    expect(refetch).toHaveBeenCalledOnce()
    expect(result.current.runPreparationReady).toBe(false)
    expect(result.current.runPreparationStatus).toBe('idle')
    expect(result.current.runPreparationInlineError).toBeNull()

    query.fetchStatus = 'idle'
    rerender()
    expect(result.current.runPreparationReady).toBe(true)
  })

  it('uses the canonical preview preparation copy and publish semantics', async () => {
    mockUsePreviewRun.mockReturnValue({
      data: runPreview({
        readiness: {
          issues: [{
            code: 'missing_image_version',
            blocking: true,
            node_id: 'node-1',
            file_path: null,
            message: 'Publish the latest image before running.',
            hint: null,
          }],
        },
        preparation: {
          requires_publish: true,
          blocked_reason: null,
          action_label: 'Publish and Run',
          description: 'Publish attachment changes before starting the run.',
          tooltip: 'Publish attachment changes before running',
          repo_rows: [],
        },
      }),
      error: null,
      isLoading: false,
      fetchStatus: 'idle',
      refetch: vi.fn(),
    })
    const { result } = renderState()

    await act(async () => {
      await result.current.handleRunPipeline()
    })

    await waitFor(() => {
      expect(result.current.runPreparationActionLabel).toBe('Publish and Run')
    })
    expect(result.current.actionRunDisabledReason).toBeUndefined()
    expect(result.current.runPreparationReady).toBe(true)
  })

  it('keeps Run enabled when readiness only reports non-blocking artifact warnings', async () => {
    mockUsePreviewRun.mockReturnValue({
      data: runPreview({
        readiness: {
          issues: [{
            code: 'missing_code_bundle',
            blocking: false,
            node_id: 'node-1',
            file_path: 'blocks/train.py',
            message: 'No code bundle is uploaded for this commit.',
            hint: 'Upload via athena_code_bundle.',
          }],
        },
      }),
      error: null,
      isLoading: false,
      fetchStatus: 'idle',
      refetch: vi.fn(),
    })
    const { result } = renderState()

    await act(async () => {
      await result.current.handleRunPipeline()
    })

    expect(result.current.runPreparationReady).toBe(true)
    expect(result.current.runPreparationInlineError).toBeNull()
  })

  it('uses a preview source blocker as the concise inline error', async () => {
    const rows = [{
      key: 'attachment:attachment-2:def456',
      repo_url: 'https://github.com/test/extra.git',
      branch_name: 'extra',
      commit_sha: 'def456',
      is_dirty: false,
    }]
    mockUsePreviewRun.mockReturnValue({
      data: runPreview({
        preparation: {
          requires_publish: false,
          blocked_reason: 'Prepare the selected attachment before running.',
          action_label: 'Run',
          description: 'Prepare the selected attachment before running.',
          tooltip: 'Run unavailable',
          repo_rows: rows,
        },
      }),
      error: null,
      isLoading: false,
      fetchStatus: 'idle',
      refetch: vi.fn(),
    })
    const { result } = renderState()

    await act(async () => {
      await result.current.handleRunPipeline()
    })
    expect(result.current.actionRunDisabledReason).toBeUndefined()
    expect(result.current.runPreparationStatus).toBe('idle')
    expect(result.current.runPreparationReady).toBe(false)
    expect(result.current.runPreparationInlineError).toBe(
      'Prepare the selected attachment before running.',
    )
  })

  it('applies updated execution blockers to the open dialog', async () => {
    const query = {
      data: runPreview(),
      error: null,
      isLoading: false,
      fetchStatus: 'idle',
      refetch: vi.fn(),
    }
    mockUsePreviewRun.mockReturnValue(query)
    const { result, rerender } = renderState()
    await act(async () => {
      await result.current.handleRunPipeline()
    })
    expect(result.current.runPreparationReady).toBe(true)

    query.data = runPreview({
      readiness: {
        issues: [{
          code: 'missing_image_version',
          blocking: true,
          node_id: 'node-1',
          file_path: null,
          message: 'The selected image has no published version.',
          hint: null,
        }],
      },
    })
    rerender()

    expect(result.current.actionRunDisabledReason).toBeUndefined()
    expect(result.current.runPreparationReady).toBe(false)
    expect(result.current.runPreparationInlineError).toBe(
      'The selected image has no published version.',
    )
  })
})
