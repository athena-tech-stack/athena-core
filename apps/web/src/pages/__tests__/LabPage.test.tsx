import { fireEvent, render, screen, waitFor } from '@testing-library/react'
import { MemoryRouter, Route, Routes } from 'react-router-dom'
import { beforeEach, describe, expect, it, vi } from 'vitest'

import LabPage from '../LabPage'
import { ApiError } from '@/api/client'
import type { AgentSurfaceTarget, SessionSurfaceTarget } from '@/types'

vi.mock('@/components/references/ReferenceProvider', () => ({
  ReferenceProvider: ({ children }: { children: React.ReactNode }) => <>{children}</>,
}))

interface ChildProps {
  activeSession?: { id: string; title: string } | null
  activeTranscriptId?: string | null
  canManageSessions?: boolean
  canRun?: boolean
  children?: React.ReactNode
  description?: React.ReactNode
  initialDirective?: string | null
  isRunning?: boolean
  attachmentSource?: {
    state: 'loading' | 'unavailable' | 'ready'
    retry?: () => void | Promise<unknown>
  }
  labId?: string
  loadError?: boolean
  onActiveTranscriptChange?: (id: string) => void
  onBuildWorkflow?: () => void
  onCancel?: () => void
  onChange?: (value: string | null) => void
  onClose?: () => void
  onCreateSession?: () => void
  onExited?: () => void
  onInitialDirectiveConsumed?: () => void
  onOpenRegistry?: (tab: 'workflows' | 'blocks' | 'inspectors') => void
  onOpenSessionSurface?: (target: SessionSurfaceTarget) => void
  onOpenAgentSurface?: (target: AgentSurfaceTarget) => void
  onPrepare?: () => void
  onRequestCreateSession?: () => void
  onRetryLoad?: () => void
  onRetrySessionPreparation?: () => void
  onRunListModeChange?: (mode: 'all' | 'session') => void
  onRunPipeline?: () => void
  onRunSelected?: (id: string) => void
  onSelectEndpoint?: (id: string) => void
  onSelectIdentity?: (id: string) => void
  onSessionDeleted?: (id: string) => void
  onSelectSession?: (id: string) => void
  beginSessionRunNavigation?: (sessionId: string) => (id: string) => void
  onTabChange?: (tab: 'runs' | 'workspace' | 'runsView' | 'compute' | 'credentials') => void
  onToggleSessionPanel?: () => void
  title?: React.ReactNode
}

const mocks = vi.hoisted(() => ({
  api: {
    lab: null as Record<string, unknown> | null,
    labLoading: false,
    labError: null as Error | null,
    sessions: [] as Array<Record<string, unknown>>,
    sessionsLoading: false,
    sessionsError: false,
    exactSession: undefined as Record<string, unknown> | null | undefined,
    exactSessionLoading: false,
    exactSessionError: null as Error | null,
    workspaces: [] as Array<Record<string, unknown>>,
    workspacesLoading: false,
    workspacesError: false,
    runs: [] as Array<Record<string, unknown>>,
    runsLoading: false,
    runsError: false,
    pools: [] as Array<Record<string, unknown>>,
    computeSummaryLoading: false,
    computeSummaryError: false,
  },
  surface: {} as Record<string, unknown>,
  workflow: {} as Record<string, unknown>,
  persistSessionDemand: vi.fn(async () => undefined),
  selectEndpoint: vi.fn(),
  clearEndpoint: vi.fn(),
  closeAgentPanel: vi.fn(),
  openAgentPanel: vi.fn(),
  startResizing: vi.fn(),
  labEvents: vi.fn(),
  surfaceHook: vi.fn(),
  setActiveTab: vi.fn(),
  setRunError: vi.fn(),
  setRunPreparationStatus: vi.fn(),
  executeRun: vi.fn(async () => undefined),
  handleRunPipeline: vi.fn(async () => undefined),
  refetchLab: vi.fn(),
  refetchSessions: vi.fn(),
  refetchExactSession: vi.fn(),
  refetchWorkspaces: vi.fn(),
  refetchRuns: vi.fn(),
  refetchSessionAttachments: vi.fn(),
}))

vi.mock('@/api/hooks', () => ({
  useLab: () => ({
    data: mocks.api.lab,
    isLoading: mocks.api.labLoading,
    isError: mocks.api.labError !== null,
    error: mocks.api.labError,
    refetch: mocks.refetchLab,
  }),
  useSessions: () => ({
    data: mocks.api.sessionsError ? undefined : mocks.api.sessions,
    isLoading: mocks.api.sessionsLoading,
    isError: mocks.api.sessionsError,
    error: mocks.api.sessionsError ? new Error('sessions unavailable') : null,
    refetch: mocks.refetchSessions,
  }),
  useSession: () => ({
    data: mocks.api.exactSession,
    isLoading: mocks.api.exactSessionLoading,
    error: mocks.api.exactSessionError,
    refetch: mocks.refetchExactSession,
  }),
  usePrepareSession: () => ({ mutateAsync: mocks.persistSessionDemand }),
  useWorkspaces: () => ({
    data: mocks.api.workspacesError ? undefined : { workspaces: mocks.api.workspaces },
    isLoading: mocks.api.workspacesLoading,
    isError: mocks.api.workspacesError,
    refetch: mocks.refetchWorkspaces,
  }),
  useRuns: () => ({
    data: mocks.api.runsError ? undefined : { pages: [{ runs: mocks.api.runs }] },
    isLoading: mocks.api.runsLoading,
    isError: mocks.api.runsError,
    refetch: mocks.refetchRuns,
  }),
}))

vi.mock('@/api/hooks/compute', () => ({
  useComputeSummary: () => ({
    data: mocks.api.computeSummaryLoading || mocks.api.computeSummaryError
      ? undefined
      : { pools: mocks.api.pools },
    isLoading: mocks.api.computeSummaryLoading,
    isError: mocks.api.computeSummaryError,
  }),
}))

vi.mock('@/components/compute/useComputeEndpointSelection', () => ({
  useComputeEndpointSelection: () => ({
    selectedEndpointId: 'endpoint-1',
    selectEndpoint: mocks.selectEndpoint,
    clearEndpoint: mocks.clearEndpoint,
  }),
}))

vi.mock('@/hooks/useAgentPanel', async (importOriginal) => ({
  ...await importOriginal<typeof import('@/hooks/useAgentPanel')>(),
  useAgentPanel: () => ({
    showAgent: Boolean(mocks.surface.showAgent),
    isAgentMounted: Boolean(mocks.surface.showAgent),
    agentPanelWidth: 420,
    rightOffset: 420,
    openAgentPanel: mocks.openAgentPanel,
    closeAgentPanel: mocks.closeAgentPanel,
    startResizing: mocks.startResizing,
    isResizing: false,
  }),
}))

vi.mock('@/hooks/useLabPageSurfaceState', () => ({
  useLabPageSurfaceState: (options: unknown) => {
    mocks.surfaceHook(options)
    return mocks.surface
  },
}))

vi.mock('@/hooks/useLabWorkflowRunState', () => ({
  useLabWorkflowRunState: () => mocks.workflow,
}))


vi.mock('@/hooks/useLabEvents', () => ({
  useLabEvents: mocks.labEvents,
}))

vi.mock('@/stores/auth', () => ({
  useAuthStore: (selector: (state: { token: string }) => unknown) => selector({ token: 'token' }),
}))

vi.mock('@/api/queryCachePrincipalBoundary', () => ({
  principalCacheKeyFromToken: () => 'user-1',
}))

vi.mock('@/context/AgentAttachmentContext', () => ({
  AgentAttachmentProvider: ({ children }: ChildProps) => <>{children}</>,
}))

vi.mock('@/components/WorkspacePanel', () => ({
  WorkspacePanel: (props: ChildProps) => (
    <section>
      Workspace panel
      {props.loadError && <div role="alert">Unable to load workspace state.</div>}
      {props.loadError && <button onClick={props.onRetryLoad}>Retry workspace state</button>}
      {props.onCreateSession && <button onClick={props.onCreateSession}>Create from workspace</button>}
      {props.onRetrySessionPreparation && (
        <button onClick={props.onRetrySessionPreparation}>Retry preparation</button>
      )}
    </section>
  ),
}))

vi.mock('@/components/SessionsPanel', () => ({
  SessionsPanel: (props: ChildProps) => (
    <section>
      Sessions panel
      {props.onSessionDeleted && <button onClick={() => props.onSessionDeleted?.('session-1')}>Delete session</button>}
      {props.onSelectSession && <button onClick={() => props.onSelectSession?.('session-2')}>Select session</button>}
    </section>
  ),
}))

vi.mock('@/components/compute/PoolsPanel', () => ({
  PoolsPanel: (props: ChildProps) => (
    <button onClick={() => props.onSelectEndpoint?.('endpoint-2')}>Pools panel</button>
  ),
}))

vi.mock('@/components/compute/RunProfilePicker', () => ({
  RunProfilePicker: (props: ChildProps) => (
    <button onClick={() => props.onChange?.('profile-2')}>Run profile picker</button>
  ),
}))

vi.mock('@/components/compute/ComputeIdentitiesSection', () => ({
  ComputeIdentitiesSection: (props: ChildProps) => (
    <button onClick={() => props.onSelectIdentity?.('identity-1')}>Compute identities</button>
  ),
}))

vi.mock('@/components/compute/RunProfilesSection', () => ({
  RunProfilesSection: () => <div>Run profiles</div>,
}))

vi.mock('@/components/compute/SelectedEndpointRuns', () => ({
  SelectedEndpointRuns: (props: ChildProps) => (
    <button onClick={props.onBuildWorkflow}>Endpoint runs</button>
  ),
}))

vi.mock('@/components/CredentialsPanel', () => ({ default: () => <div>Credentials panel</div> }))

vi.mock('@/components/session/SessionPanel', () => ({
  default: (props: ChildProps) => (
    <section>
      Session panel
      <button onClick={() => props.onActiveTranscriptChange?.('agent-2')}>Change agent</button>
      <button onClick={() => props.beginSessionRunNavigation?.('session-1')('run-2')}>Start session run</button>
      <button onClick={props.onRequestCreateSession}>Request session</button>
    </section>
  ),
}))

vi.mock('@/components/ui/PanelResizeHandle', () => ({
  default: (props: { onMouseDown?: () => void }) => (
    <button onMouseDown={props.onMouseDown}>Resize panel</button>
  ),
}))

vi.mock('@/components/session/CreateSessionDialog', () => ({
  default: (props: ChildProps & { open?: boolean }) => (
    props.open ? (
      <section
        data-testid="create-session-dialog"
        data-attachment-source={props.attachmentSource?.state}
      >
        <button onClick={props.onClose}>Create session dialog</button>
        {props.attachmentSource?.state === 'unavailable' ? (
          <button onClick={props.attachmentSource.retry}>Retry create-session attachments</button>
        ) : null}
      </section>
    ) : null
  ),
}))

vi.mock('@/components/dag/EditableDagCanvas', () => ({
  default: (props: ChildProps) => (
    <section>
      Editable canvas
      <button onClick={() => props.onOpenRegistry?.('blocks')}>Open registry</button>
      <button onClick={props.onRunPipeline}>Run from workflow interface</button>
    </section>
  ),
}))

vi.mock('@/components/lab/WorkflowInputsForm', () => ({
  WorkflowInputsForm: () => <div>Workflow inputs</div>,
  WorkflowOutputsSummary: ({ outputs }: { outputs: string[] }) => (
    <div>Workflow outputs: {outputs.join(', ')}</div>
  ),
}))

vi.mock('@/components/dag/WorkflowTabBar', () => ({
  default: (props: ChildProps) => (
    <button disabled={!props.canRun || props.isRunning} onClick={props.onRunPipeline}>
      Workflow tabs
    </button>
  ),
}))

vi.mock('@/components/panels/RegistryModal', () => ({
  default: (props: ChildProps & { open?: boolean }) => (
    props.open ? <button onClick={props.onClose}>Registry modal</button> : null
  ),
}))

vi.mock('@/components/ErrorBoundary', () => ({
  ErrorBoundary: ({ children }: ChildProps) => <>{children}</>,
}))



vi.mock('@/components/run/EmptyRunsState', () => ({
  EmptyRunsState: (props: ChildProps) => (
    <section>
      <h2>{props.title}</h2>
      {Reflect.get(props, 'action') as React.ReactNode}
    </section>
  ),
}))

vi.mock('@/components/run/RunListItem', () => ({
  RunListItem: (props: ChildProps & { runName?: string; meta?: React.ReactNode }) => (
    <div>{props.runName}{props.meta}</div>
  ),
}))

vi.mock('@/components/run/RunsSection', () => ({
  RunsSection: ({ title, children }: ChildProps) => (
    <section><h2>{title}</h2>{children}</section>
  ),
}))

vi.mock('@/components/run/RunView', () => ({
  default: (props: ChildProps) => (
    <section>
      Run view
      <button onClick={() => props.onRunSelected?.('run-2')}>Select run</button>
      <button onClick={() => props.onRunListModeChange?.('session')}>Filter session</button>
      <button onClick={() => props.onOpenSessionSurface?.({ sessionId: 'session-2' })}>Open linked session</button>
      <button onClick={() => props.onOpenAgentSurface?.({ sessionId: 'session-2', agentId: 'controller-agent', controller: { runId: 'run-1', nodeId: 'node-1' } })}>Open linked agent</button>
      <button onClick={props.onBuildWorkflow}>Build workflow</button>
      {props.inspectorAttachmentSourceError && (
        <button onClick={props.onRetryInspectorAttachmentSource}>
          Retry inspector attachments
        </button>
      )}
    </section>
  ),
}))

vi.mock('@/pages/lab/LabPageTabs', () => ({
  LabPageTabs: (props: ChildProps) => (
    <nav>
      <button onClick={() => props.onTabChange?.('runsView')}>Runs view tab</button>
      <button onClick={() => props.onTabChange?.('workspace')}>Workspace tab</button>
      <button onClick={props.onToggleSessionPanel}>Toggle agent</button>
    </nav>
  ),
}))

vi.mock('@/pages/lab/LabPageDialogs', () => ({
  RunPreparationDialog: (props: ChildProps) => (
    <section>
      Run preparation
      <button onClick={props.onPrepare}>Prepare run</button>
      <button onClick={props.onCancel}>Cancel preparation</button>
      <button onClick={props.onExited}>Exit preparation</button>
      {Reflect.get(props, 'workflowInterface') as React.ReactNode}
      {Reflect.get(props, 'runProfilePicker') as React.ReactNode}
    </section>
  ),
}))

function session(id = 'session-1') {
  return {
    id,
    title: `Session ${id}`,
    created_by_user_id: 'user-1',
    status: 'idle',
    authoring_compute_pool_id: null,
    authoring_pool_version: 0,
    pending_directive_count: 0,
    open_transcript_id: null,
    active_runtime: null,
    created_at: '2026-08-25T00:00:00Z',
    last_activity: '2026-08-25T00:00:00Z',
  }
}

function resetState() {
  mocks.api.lab = {
    id: 'lab-1',
    name: 'Coverage Lab',
    default_branch: 'main',
    capabilities: { can_manage_sessions: true },
  }
  mocks.api.labLoading = false
  mocks.api.labError = null
  mocks.api.sessions = []
  mocks.api.sessionsLoading = false
  mocks.api.sessionsError = false
  mocks.api.exactSession = undefined
  mocks.api.exactSessionLoading = false
  mocks.api.exactSessionError = null
  mocks.api.workspaces = []
  mocks.api.workspacesLoading = false
  mocks.api.workspacesError = false
  mocks.api.runs = []
  mocks.api.runsLoading = false
  mocks.api.runsError = false
  mocks.api.pools = [{ id: 'pool-1' }]
  mocks.api.computeSummaryLoading = false
  mocks.api.computeSummaryError = false

  mocks.surface = {
    activeSession: null,
    activeRunsViewRunId: null,
    activeTab: 'runs',
    agentDirective: null,
    agentIdParam: null,
    closeCreateSessionDialog: vi.fn(),
    createSessionDialogOpen: false,
    handleSessionCreateRequested: vi.fn(),
    handleSessionCreated: vi.fn(),
    handleSessionInitialDirectiveConsumed: vi.fn(),
    sessionIdParam: null,
    runsViewFilterMode: 'all',
    handleSelectSessionSurface: vi.fn(),
    handleToggleSessionPanel: vi.fn(),
    linkedSessionContext: null,
    openRunSessionSurface: vi.fn(),
    openSessionSurface: vi.fn(),
    openAgentSurface: vi.fn(),
    openRunView: vi.fn(),
    beginRunNavigation: vi.fn(() => mocks.surface.openRunView),
    invalidateRunNavigation: vi.fn(),
    runOpenRequest: null,
    reconcileRunSelection: vi.fn(),
    setActiveTab: mocks.setActiveTab,
    setRunsViewFilterMode: vi.fn(),
    selectTranscript: vi.fn(),
    showAgent: false,
  }

  mocks.workflow = {
    actionRunDisabledReason: null,
    activeWorkflowId: 'workflow-1',
    activeWorkflowSourceId: 'source-1',
    blocks: [{ id: 'block-1' }],
    resetRunPreparationDialog: vi.fn(),
    dagSpec: { nodes: [{ id: 'node-1' }], edges: [] },
    inputsNodeInputs: [],
    outputsNodeOutputs: [],
    workflowInputSpecs: [],
    workflowInputValues: {},
    workflowInputErrors: {},
    workflowInputsValid: true,
    setWorkflowInputValue: vi.fn(),
    executeRun: mocks.executeRun,
    handleRunPipeline: mocks.handleRunPipeline,
    inspectors: [{ id: 'inspector-1' }],
    isDiscoveryLoading: false,
    isRunningPipeline: false,
    sessionAttachments: [],
    sessionAttachmentsLoading: false,
    sessionAttachmentsUnavailable: false,
    refetchSessionAttachments: mocks.refetchSessionAttachments,
    runError: null,
    runPreparationActionLabel: 'Run',
    runPreparationBusyLabel: 'Preparing',
    runPreparationInlineError: null,
    runPreparationReady: true,
    runPreparationStatus: null,
    selectedRunProfile: null,
    setActiveWorkflowId: vi.fn(),
    setSelectedRunProfile: vi.fn(),
    setRunError: mocks.setRunError,
    setRunPreparationStatus: mocks.setRunPreparationStatus,
    sources: [],
    workflowDiscovery: null,
    workflows: [{ id: 'workflow-1' }],
  }
}

function renderPage(query = '') {
  return render(
    <MemoryRouter initialEntries={[`/app/labs/lab-1${query}`]}>
      <Routes>
        <Route path="/app/labs/:labId" element={<LabPage />} />
      </Routes>
    </MemoryRouter>,
  )
}

describe('LabPage', () => {
  beforeEach(() => {
    vi.clearAllMocks()
    resetState()
  })

  it('returns Settings to Home when no settings sections remain available', () => {
    mocks.surface.activeTab = 'settings'
    renderPage()

    expect(mocks.setActiveTab).toHaveBeenCalledWith('runs')
    expect(screen.queryByRole('region', { name: 'Lab details' })).not.toBeInTheDocument()
  })

  it('retains visited tab DOM and scroll, resetting session-bound Runs on session change', () => {
    mocks.api.sessions = [session()]
    mocks.surface.activeSession = session()
    mocks.surface.activeTab = 'runsView'
    const page = () => (
      <MemoryRouter initialEntries={['/app/labs/lab-1']}>
        <Routes><Route path="/app/labs/:labId" element={<LabPage />} /></Routes>
      </MemoryRouter>
    )
    const { rerender } = render(page())
    const run = screen.getByText('Run view')
    expect(screen.queryByText('Credentials panel')).toBeNull()
    mocks.surface.activeTab = 'credentials'
    rerender(page())
    const credentials = screen.getByText('Credentials panel')
    const scroller = credentials.closest('[class*="overflow-y-auto"]')!
    scroller.scrollTop = 125
    expect(run).not.toBeVisible()
    mocks.surface.activeTab = 'runsView'
    rerender(page())
    expect(screen.getByText('Run view')).toBe(run)
    expect(run).toBeVisible()
    mocks.surface.activeTab = 'credentials'
    rerender(page())
    expect(screen.getByText('Credentials panel')).toBe(credentials)
    expect(scroller.scrollTop).toBe(125)
    mocks.surface.activeSession = session('session-2')
    mocks.surface.sessionIdParam = 'session-2'
    rerender(page())
    expect(screen.queryByText('Run view')).toBeNull()
    expect(screen.getByText('Credentials panel')).toBe(credentials)
  })

  it('keeps the Run canvas mounted when switching between its controller Agents', () => {
    mocks.surface.activeTab = 'runsView'
    mocks.surface.activeRunsViewRunId = 'run-1'
    mocks.surface.activeSession = session()
    const page = () => (
      <MemoryRouter initialEntries={['/app/labs/lab-1']}>
        <Routes><Route path="/app/labs/:labId" element={<LabPage />} /></Routes>
      </MemoryRouter>
    )
    const { rerender } = render(page())
    const canvas = screen.getByText('Run view')
    for (const id of ['session-2', 'session-3']) {
      mocks.surface.sessionIdParam = id
      mocks.surface.activeSession = session(id)
      mocks.surface.agentIdParam = `agent-${id}`
      mocks.surface.linkedSessionContext = { runId: 'run-1', nodeId: 'node-1', sessionId: id }
      rerender(page())
      expect(screen.getByText('Run view')).toBe(canvas)
    }
  })

  it('renders loading and confirmed missing lab states', () => {
    mocks.api.labLoading = true
    const { container, rerender } = renderPage()
    expect(screen.getByRole('status', { name: 'Loading lab' })).toBeInTheDocument()
    expect(container.querySelector('.animate-pulse')).toBeInTheDocument()

    mocks.api.labLoading = false
    mocks.api.lab = null
    mocks.api.labError = new ApiError(404, 'Not Found', {
      failure: {
        kind: 'not_found',
        code: 'lab_not_found',
        message: 'Lab was not found',
        retryable: false,
        certainty: 'known',
      },
    })
    rerender(
      <MemoryRouter initialEntries={['/app/labs/lab-1']}>
        <Routes><Route path="/app/labs/:labId" element={<LabPage />} /></Routes>
      </MemoryRouter>,
    )
    expect(screen.getByRole('heading', { name: 'Lab not found' })).toBeInTheDocument()
    expect(screen.getByRole('link', { name: 'Labs' })).toHaveAttribute('href', '/app/labs')
  })

  it('reserves Lab Not Found for a confirmed missing lab', async () => {
    mocks.api.lab = null
    mocks.api.labError = new ApiError(503, 'Service Unavailable', {
      failure: {
        kind: 'unavailable',
        code: 'lab_unavailable',
        message: 'Lab is unavailable',
        retryable: true,
        certainty: 'known',
      },
    })
    const { rerender } = renderPage()

    expect(screen.getByRole('heading', { name: 'Could not load lab' })).toBeInTheDocument()
    expect(screen.queryByRole('heading', { name: 'Lab not found' })).not.toBeInTheDocument()
    fireEvent.click(screen.getByRole('button', { name: 'Retry' }))
    expect(mocks.refetchLab).toHaveBeenCalledOnce()

    mocks.api.labError = new ApiError(404, 'Not Found', {
      failure: {
        kind: 'not_found',
        code: 'lab_not_found',
        message: 'Lab was not found',
        retryable: false,
        certainty: 'known',
      },
    })
    rerender(
      <MemoryRouter initialEntries={['/app/labs/lab-1']}>
        <Routes><Route path="/app/labs/:labId" element={<LabPage />} /></Routes>
      </MemoryRouter>,
    )
    expect(screen.getByRole('heading', { name: 'Lab not found' })).toBeInTheDocument()
  })

  it('does not project failed workspace and run reads as empty states', () => {
    mocks.api.sessions = [session()]
    mocks.surface.activeSession = session()
    mocks.api.workspacesError = true
    mocks.api.runsError = true

    const { rerender } = renderPage()

    expect(screen.getByRole('alert')).toHaveTextContent('Unable to load workspace state.')
    expect(screen.getByRole('heading', { name: 'Unable to load runs' })).toBeInTheDocument()
    expect(screen.queryByRole('heading', { name: 'No runs' })).not.toBeInTheDocument()

    mocks.surface.activeTab = 'workspace'
    rerender(
      <MemoryRouter initialEntries={['/app/labs/lab-1']}>
        <Routes><Route path="/app/labs/:labId" element={<LabPage />} /></Routes>
      </MemoryRouter>,
    )
    expect(screen.getByRole('heading', { name: 'Could not load workspace state' })).toBeInTheDocument()
    expect(screen.queryByRole('heading', { name: 'No repositories synced' })).not.toBeInTheDocument()
  })

  it('does not project a failed session-attachment read as an empty workspace surface', () => {
    mocks.api.sessions = [session()]
    mocks.surface.activeSession = session()
    mocks.workflow.sessionAttachmentsUnavailable = true

    const { rerender } = renderPage()

    expect(screen.getByRole('alert')).toHaveTextContent('Unable to load workspace state.')
    expect(mocks.persistSessionDemand).not.toHaveBeenCalled()
    fireEvent.click(screen.getByRole('button', { name: 'Retry workspace state' }))
    expect(mocks.refetchSessionAttachments).toHaveBeenCalledOnce()

    mocks.surface.activeTab = 'runsView'
    rerender(
      <MemoryRouter initialEntries={['/app/labs/lab-1']}>
        <Routes><Route path="/app/labs/:labId" element={<LabPage />} /></Routes>
      </MemoryRouter>,
    )
    fireEvent.click(screen.getByRole('button', { name: 'Retry inspector attachments' }))
    expect(mocks.refetchSessionAttachments).toHaveBeenCalledTimes(2)
  })

  it('preserves attachment unavailability at the create-session dialog boundary', () => {
    mocks.surface.activeSession = session()
    mocks.surface.createSessionDialogOpen = true
    mocks.workflow.sessionAttachmentsUnavailable = true

    renderPage()

    expect(screen.getByTestId('create-session-dialog')).toHaveAttribute(
      'data-attachment-source',
      'unavailable',
    )
    fireEvent.click(screen.getByRole('button', { name: 'Retry create-session attachments' }))
    expect(mocks.refetchSessionAttachments).toHaveBeenCalledOnce()
  })

  it('keeps session selection unresolved when the first session read fails', () => {
    mocks.api.sessionsError = true

    renderPage()

    expect(screen.getByRole('heading', { name: 'Could not load sessions' })).toBeInTheDocument()
    expect(screen.queryByText('Sessions panel')).not.toBeInTheDocument()
    expect(mocks.surfaceHook).toHaveBeenLastCalledWith(expect.objectContaining({
      sessions: [],
      sessionsLoading: false,
    }))
    fireEvent.click(screen.getByRole('button', { name: 'Retry' }))
    expect(mocks.refetchSessions).toHaveBeenCalledOnce()
  })

  it.each(['missing', 'failed'])('keeps the Home session list visible when the linked session is %s', (outcome) => {
    mocks.api.sessions = [session('session-1')]
    mocks.api.exactSession = outcome === 'missing' ? null : undefined
    mocks.api.exactSessionError = outcome === 'failed' ? new Error('Session unavailable') : null
    mocks.surface.sessionIdParam = 'archived-session'

    renderPage('?sessionId=archived-session')

    expect(screen.getByText('Sessions panel')).toBeInTheDocument()
    expect(screen.queryByRole('heading', { name: 'Could not load sessions' })).not.toBeInTheDocument()
    fireEvent.click(screen.getByRole('button', { name: 'Select session' }))
    expect(mocks.surface.handleSelectSessionSurface).toHaveBeenCalledWith('session-2')
  })

  it('shows no selected workspace for an archived session link', () => {
    mocks.api.sessions = [session('archived-session')]
    mocks.api.exactSession = null
    mocks.surface.activeTab = 'workspace'
    mocks.surface.sessionIdParam = 'archived-session'

    renderPage('?tab=workspace&sessionId=archived-session')

    expect(screen.getByRole('heading', { name: 'No session selected' })).toBeInTheDocument()
    expect(screen.queryByRole('heading', { name: 'Could not load sessions' })).not.toBeInTheDocument()
    expect(mocks.surfaceHook).toHaveBeenLastCalledWith(expect.objectContaining({
      requestedSession: null,
    }))
  })

  it('uses the session unavailable retry for a failed exact Session read', () => {
    mocks.api.sessions = [session('session-1')]
    mocks.api.exactSessionError = new Error('exact Session unavailable')
    mocks.surface.activeTab = 'workspace'
    mocks.surface.sessionIdParam = 'unlisted-session'

    renderPage('?tab=workspace&sessionId=unlisted-session')

    expect(screen.getByRole('heading', { name: 'Could not load sessions' })).toBeInTheDocument()
    expect(screen.queryByRole('heading', { name: 'No session selected' })).not.toBeInTheDocument()
    fireEvent.click(screen.getByRole('button', { name: 'Retry' }))
    expect(mocks.refetchExactSession).toHaveBeenCalledOnce()
    expect(mocks.refetchSessions).not.toHaveBeenCalled()
  })

  it('keeps the workspace and Run action available without a preview banner after a failed check', () => {
    mocks.api.sessions = [session()]
    mocks.api.workspaces = [{ id: 'workspace-1' }]
    mocks.surface.activeSession = session()
    mocks.surface.activeTab = 'workspace'
    mocks.workflow.runPreparationReady = false

    renderPage()

    expect(screen.getByText('Editable canvas')).toBeInTheDocument()
    expect(screen.queryByRole('alert')).not.toBeInTheDocument()
    expect(screen.queryByRole('button', { name: /retry/i })).not.toBeInTheDocument()
    expect(screen.getByRole('button', { name: 'Workflow tabs' })).toBeEnabled()
    fireEvent.click(screen.getByRole('button', { name: 'Workflow tabs' }))
    expect(mocks.handleRunPipeline).toHaveBeenCalledOnce()
  })

  it('renders the home surface and routes empty-state actions through session ownership', () => {
    mocks.surface.handleSessionDeleted = vi.fn()
    renderPage()

    expect(screen.getByText('Sessions panel')).toBeInTheDocument()
    expect(screen.getByText('Workspace panel')).toBeInTheDocument()
    expect(screen.getByRole('heading', { name: 'No runs' })).toBeInTheDocument()
    fireEvent.click(screen.getByRole('button', { name: 'New session' }))
    expect(mocks.surface.handleSessionCreateRequested).toHaveBeenCalledOnce()
    fireEvent.click(screen.getByRole('button', { name: 'Select session' }))
    expect(mocks.surface.handleSelectSessionSurface).toHaveBeenCalledWith('session-2')
    fireEvent.click(screen.getByRole('button', { name: 'Delete session' }))
    expect(mocks.surface.handleSessionDeleted).toHaveBeenCalledWith('session-1')
  })

  it.each(['branch', 'commit'] as const)('renders recent %s-based runs, prepares demand, and retries explicitly', async (refKind) => {
    const commitSha = 'ae12f868289be998c28cac1d66c982bfbd9cd036'
    mocks.api.sessions = [session()]
    mocks.api.workspaces = [{
      id: 'workspace-1',
      connected_daemons: [{
        compute_endpoint_id: 'endpoint-1',
        compute_pool_id: 'pool-1',
        connection_generation: 1,
      }],
    }]
    mocks.api.runs = [{
      id: 'run-1',
      run_number: 4,
      name: 'Train model',
      status: 'running',
      lifecycle: {
        display_status: 'running',
        display_label: 'Running',
        display_tone: 'active',
      },
      launch_source: {
        kind: 'published_ref',
        repo_id: 'github.com/athena/repo',
        repo_url: 'https://github.com/athena/repo.git',
        commit_sha: commitSha,
        requested_ref: refKind === 'branch'
          ? { kind: 'branch', branch_name: 'main' }
          : { kind: 'commit', commit_sha: commitSha },
      },
      created_at: '2026-08-25T00:00:00Z',
      graph: { nodes: [], edges: [] },
    }]
    mocks.surface.activeSession = session()
    mocks.surface.sessionIdParam = 'session-1'
    mocks.workflow.sessionAttachments = [{
      attachment_id: 'attachment-1',
      workspace_id: 'workspace-1',
      position: 0,
      version: 1,
    }]

    renderPage('?sessionId=session-1')

    await waitFor(() => expect(mocks.persistSessionDemand).toHaveBeenCalledWith({
      labId: 'lab-1',
      sessionId: 'session-1',
    }))
    expect(screen.getByText('Train model')).toBeInTheDocument()
    const sourceTitle = refKind === 'branch' ? 'Branch: main' : `Commit: ${commitSha}`
    expect(screen.getByLabelText(sourceTitle))
      .toHaveTextContent(refKind === 'branch' ? 'main' : 'ae12f86')
    expect(screen.queryByText('detached')).not.toBeInTheDocument()
    fireEvent.click(screen.getByRole('button', { name: 'Retry preparation' }))
    await waitFor(() => expect(mocks.persistSessionDemand).toHaveBeenCalledTimes(2))
  })

  it('prepares active session demand after the compute summary read fails', async () => {
    mocks.api.sessions = [session()]
    mocks.api.computeSummaryError = true
    mocks.surface.activeSession = session()
    mocks.surface.sessionIdParam = 'session-1'

    renderPage('?sessionId=session-1')

    await waitFor(() => expect(mocks.persistSessionDemand).toHaveBeenCalledWith({
      labId: 'lab-1',
      sessionId: 'session-1',
    }))
  })

  it('wires compute and credentials surfaces without mixing endpoint and identity selection', () => {
    mocks.surface.activeTab = 'compute'
    const { rerender } = renderPage()

    fireEvent.click(screen.getByRole('button', { name: 'Pools panel' }))
    expect(mocks.selectEndpoint).toHaveBeenCalledWith('endpoint-2')
    fireEvent.click(screen.getByRole('button', { name: 'Compute identities' }))
    expect(mocks.clearEndpoint).toHaveBeenCalledOnce()
    fireEvent.click(screen.getByRole('button', { name: 'Endpoint runs' }))
    expect(mocks.setActiveTab).toHaveBeenCalledWith('workspace')

    mocks.surface.activeTab = 'credentials'
    rerender(
      <MemoryRouter initialEntries={['/app/labs/lab-1']}>
        <Routes><Route path="/app/labs/:labId" element={<LabPage />} /></Routes>
      </MemoryRouter>,
    )
    expect(screen.getByText('Credentials panel')).toBeInTheDocument()
  })

  it('renders each workspace state and drives preparation and registry actions', async () => {
    mocks.surface.activeTab = 'workspace'
    const { rerender } = renderPage()
    expect(screen.getByRole('heading', { name: 'No session selected' })).toBeInTheDocument()

    mocks.surface.activeSession = session()
    rerender(
      <MemoryRouter initialEntries={['/app/labs/lab-1']}>
        <Routes><Route path="/app/labs/:labId" element={<LabPage />} /></Routes>
      </MemoryRouter>,
    )
    expect(screen.getByRole('heading', { name: 'No repositories synced' })).toBeInTheDocument()
    fireEvent.click(screen.getByRole('button', { name: 'Go to Home' }))
    expect(mocks.setActiveTab).toHaveBeenCalledWith('runs')

    mocks.api.workspaces = [{ id: 'workspace-1', connected_daemons: [] }]
    mocks.workflow.runError = 'Preparation failed'
    mocks.workflow.runPreparationStatus = 'idle'
    mocks.workflow.runPreparationInlineError = 'Conflict'
    mocks.workflow.outputsNodeOutputs = ['fitness', 'summary']
    rerender(
      <MemoryRouter initialEntries={['/app/labs/lab-1']}>
        <Routes><Route path="/app/labs/:labId" element={<LabPage />} /></Routes>
      </MemoryRouter>,
    )

    expect(screen.getByText('Editable canvas')).toBeInTheDocument()
    fireEvent.click(screen.getByRole('button', { name: 'Open registry' }))
    expect(screen.getByRole('button', { name: 'Registry modal' })).toBeInTheDocument()
    fireEvent.click(screen.getByRole('button', { name: 'Run from workflow interface' }))
    expect(mocks.handleRunPipeline).toHaveBeenCalledOnce()
    mocks.handleRunPipeline.mockClear()
    fireEvent.click(screen.getByRole('button', { name: 'Workflow tabs' }))
    expect(mocks.handleRunPipeline).toHaveBeenCalledOnce()
    expect(screen.getByText('Workflow outputs: fitness, summary')).toBeInTheDocument()
    fireEvent.click(screen.getByRole('button', { name: 'Prepare run' }))
    expect(mocks.setRunPreparationStatus).toHaveBeenCalledWith('preparing')
    await waitFor(() => expect(mocks.executeRun).toHaveBeenCalledOnce())
    fireEvent.keyDown(document, { key: 'Escape' })
    expect(mocks.setRunPreparationStatus).toHaveBeenCalledWith(null)
    fireEvent.click(screen.getByText('Preparation failed').parentElement!.querySelector('button')!)
    expect(mocks.setRunError).toHaveBeenCalledWith(null)
  })

  it('keeps run-view and agent-panel callbacks scoped to the selected session', () => {
    mocks.api.sessions = [session()]
    mocks.surface.activeSession = session()
    mocks.surface.activeTab = 'runsView'
    mocks.surface.showAgent = true
    mocks.surface.agentIdParam = 'agent-1'
    mocks.surface.sessionIdParam = 'session-1'
    mocks.surface.activeRunsViewRunId = 'run-1'
    renderPage('?sessionId=session-1&agentId=agent-1')

    expect(screen.getByText('Run view')).toBeInTheDocument()
    expect(screen.getByText('Session panel')).toBeInTheDocument()
    fireEvent.click(screen.getByRole('button', { name: 'Select run' }))
    expect(mocks.surface.reconcileRunSelection).toHaveBeenCalled()
    fireEvent.click(screen.getByRole('button', { name: 'Filter session' }))
    expect(mocks.surface.setRunsViewFilterMode).toHaveBeenCalledWith('session')
    fireEvent.click(screen.getByRole('button', { name: 'Open linked session' }))
    expect(mocks.surface.openRunSessionSurface).toHaveBeenCalledWith({ sessionId: 'session-2' })
    expect(mocks.surface.openAgentSurface).not.toHaveBeenCalled()
    fireEvent.click(screen.getByRole('button', { name: 'Open linked agent' }))
    expect(mocks.surface.openAgentSurface).toHaveBeenCalledWith({
      sessionId: 'session-2', agentId: 'controller-agent', controller: { runId: 'run-1', nodeId: 'node-1' },
    })
    expect(mocks.surface.openRunSessionSurface).toHaveBeenCalledOnce()
    fireEvent.click(screen.getByRole('button', { name: 'Change agent' }))
    expect(mocks.surface.selectTranscript).toHaveBeenCalledWith('agent-2')
    fireEvent.click(screen.getByRole('button', { name: 'Start session run' }))
    expect(mocks.surface.openRunView).toHaveBeenCalledWith('run-2', {
      sessionId: 'session-1',
    })

    fireEvent.keyDown(window, { key: 'Escape' })
    expect(mocks.closeAgentPanel).toHaveBeenCalledOnce()
  })
})
