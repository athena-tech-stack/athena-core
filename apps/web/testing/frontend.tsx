import { useState } from 'react'
import { createRoot } from 'react-dom/client'
import { MemoryRouter } from 'react-router-dom'
import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { AlertCircle, AlertTriangle, Folder } from 'lucide-react'
import LoadingSpinner from '@athena/frontend/LoadingSpinner'
import StandardDialog from '@/components/ui/StandardDialog'
import DialogSelect from '@/components/ui/DialogSelect'
import DialogMultiSelect from '@/components/ui/DialogMultiSelect'
import StateView from '@/components/ui/StateView'
import CenteredLoader from '@/components/ui/CenteredLoader'
import InspectorDialogShell from '@/components/inspectors/InspectorDialogShell'
import InspectorStatus from '@/components/inspectors/InspectorStatus'
import { AuthorizationActions, AuthorizationDetail, AuthorizationRequest, AuthorizationResult, AuthorizationSummary, type AuthorizationDecision, type AuthorizationOutcome } from '@/core/auth/Authorization'
import { WorkflowInputsForm, WorkflowOutputsSummary } from '@/components/lab/WorkflowInputsForm'
import DagCanvas from '@/components/dag/DagCanvas'
import EditableDagCanvas from '@/components/dag/EditableDagCanvas'
import NestedWorkflowCanvas from '@/components/dag/NestedWorkflowCanvas'
import type { RunGraphProjection, RunAttemptProjection } from '@/types'
import '@/index.css'

const graph: RunGraphProjection = {
  nodes: ['source', 'destination', 'ordering'].map((id) => ({ id, label: id, entrypoint: id, file_path: `blocks/${id}.py`, config: {} })),
  edges: [
    { from_node: 'source', to_node: 'destination', from_output: 'value', to_input: 'value' },
    { from_node: 'source', to_node: 'ordering', from_output: null, to_input: null },
  ],
}
const client = new QueryClient({ defaultOptions: { queries: { retry: false } } })
const noop = () => {}
const authorizationOutcomes: AuthorizationOutcome[] = ['invalid-request', 'approved', 'declined', 'approve-failed', 'deny-failed', 'unverified-request']

function StateFixtures() {
  return <div className="grid gap-4" style={{ gridTemplateColumns: 'repeat(auto-fit, minmax(min(100%, 28rem), 1fr))' }}>
    <div data-case="page-empty" style={{ height: 224 }} className="min-w-0 rounded-xl border border-line">
      <StateView scope="page" kind="empty" icon={Folder} title="No labs yet" description="Create a lab to organize your work." />
    </div>
    <div data-case="pane-empty" style={{ height: 224 }} className="min-w-0 rounded-xl border border-line">
      <StateView scope="pane" kind="empty" icon={Folder} title="No files selected" description="Select a file to see its details." />
    </div>
    <div data-case="section-error" style={{ height: 224 }} className="grid min-w-0 place-items-center rounded-xl border border-line p-6">
      <StateView scope="section" icon={AlertCircle} tone="error" title="Could not load results" description="Try loading this section again." onRetry={noop} />
    </div>
    <div data-case="inline-warning" style={{ height: 224 }} className="grid min-w-0 items-center rounded-xl border border-line p-6">
      <StateView scope="inline" icon={AlertTriangle} tone="warning" title="Connection interrupted" description="Updates will resume when the connection returns." role="status" />
    </div>
    <div data-case="centered-loading" style={{ height: 224 }} className="min-w-0 rounded-xl border border-line">
      <CenteredLoader label="Loading workspace" className="h-full" />
    </div>
    <div data-case="inline-loading" style={{ height: 224 }} className="flex min-w-0 items-center justify-center gap-2 rounded-xl border border-line p-6 text-xs text-fg-muted">
      <LoadingSpinner label="Loading updates" size="xs" />
    </div>
  </div>
}

function InspectorFixtures() {
  return <div className="grid gap-4" style={{ gridTemplateColumns: 'repeat(auto-fit, minmax(min(100%, 20rem), 1fr))' }}>
    <div data-case="inspector-loading" style={{ height: 192 }} className="min-w-0 rounded-xl border border-line">
      <CenteredLoader label="Loading inspector" className="h-full" />
    </div>
    <div data-case="inspector-unavailable" style={{ height: 192 }} className="min-w-0 rounded-xl border border-line">
      <InspectorStatus message="No attachment source selected" />
    </div>
    <div data-case="inspector-failed" style={{ height: 192 }} className="min-w-0 rounded-xl border border-line">
      <InspectorStatus message="Inspector failed" onRetry={noop} role="alert" />
    </div>
  </div>
}

function AuthorizationFixtures() {
  const [cliPending, setCliPending] = useState<AuthorizationDecision | null>(null)
  const [mcpPending, setMcpPending] = useState<AuthorizationDecision | null>(null)
  return <div className="grid items-start gap-6" style={{ gridTemplateColumns: 'repeat(auto-fit, minmax(min(100%, 28rem), 1fr))' }}>
    <div data-case="authorization-cli" className="min-w-0 rounded-xl border border-line p-6">
      <AuthorizationRequest
        kind="cli"
        title="Authorize CLI"
        description="Sign in to Athena from your terminal."
        actions={<AuthorizationActions onDecide={setCliPending} pending={cliPending} approveLabel="Authorize CLI" />}
      >
        <AuthorizationSummary>
          <AuthorizationDetail label="Account">alex@example.com</AuthorizationDetail>
        </AuthorizationSummary>
      </AuthorizationRequest>
    </div>
    <div data-case="authorization-mcp" className="min-w-0 rounded-xl border border-line p-6">
      <AuthorizationRequest
        kind="mcp"
        title="Authorize Example Client"
        description="Connect this client to your Athena account."
        actions={<AuthorizationActions onDecide={setMcpPending} pending={mcpPending} />}
        footer="Only authorize clients you trust. Revoke access anytime in Settings."
      >
        <AuthorizationSummary>
          <AuthorizationDetail label="Account">alex@example.com</AuthorizationDetail>
          <AuthorizationDetail label="Return to"><code className="break-all font-mono">https://client.example.com</code></AuthorizationDetail>
        </AuthorizationSummary>
        <div className="mt-5 text-xs leading-5 text-fg-muted">
          <h2 className="mb-2 text-xs font-medium text-fg">Access</h2>
          <p>Can act with your Athena permissions across:</p>
          <ul className="my-2 list-disc space-y-1 pl-4"><li>Labs, repositories, runs, and models</li><li>Private Agents and connected endpoints</li></ul>
          <p className="mt-3">Runs and managed agents may incur charges.</p>
        </div>
      </AuthorizationRequest>
    </div>
  </div>
}

function AuthorizationResultFixtures() {
  return <div className="grid gap-4" style={{ gridTemplateColumns: 'repeat(auto-fit, minmax(min(100%, 28rem), 1fr))' }}>
    {authorizationOutcomes.map((outcome) => <div key={outcome} data-case={outcome} className="min-w-0 rounded-xl border border-line px-6">
      <AuthorizationResult outcome={outcome} />
    </div>)}
  </div>
}

export function Fixture() {
  const [open, setOpen] = useState(false)
  const [nested, setNested] = useState(false)
  const [value, setValue] = useState('one')
  const [values, setValues] = useState<string[]>([])
  const [status, setStatus] = useState('running')
  const [frozen, setFrozen] = useState(false)
  const mode = new URLSearchParams(location.search).get('mode') ?? 'typography'
  const options = [{ value: 'one', label: 'One' }, { value: 'disabled', label: 'Disabled', disabled: true }, { value: 'two', label: 'Two' }]
  return <QueryClientProvider client={client}>
    <main className="p-6" data-fixture={mode}>
      {mode === 'popup' ? <>
        <button>Before</button>
        <DialogSelect value={value} options={options} onChange={setValue} />
        <button>After</button>
      </> : mode === 'dag' ? <>
        <div className="flex gap-2 pb-4">
          {['pending', 'running', 'failed', 'succeeded'].map((state) => <button key={state} onClick={() => { setFrozen(false); setStatus(state) }}>{state}</button>)}
          <button onClick={() => { setStatus('running'); setFrozen(true) }}>Frozen</button>
        </div>
        <div data-case="live" style={{ height: 380, position: 'relative' }}>
          <DagCanvas dagSpec={graph} runStatus={frozen ? 'paused' : 'running'} attempts={[
            { id: 'attempt', node_id: 'source', status, attempt_number: 1,
              recovery: { system_retry_count: 0, block_retry_count: 0, retry_count: 0, history_complete: true, retries: [] },
              started_at: null, completed_at: null, error_message: null,
              created_at: '2026-01-01T00:00:00Z', resolution: 'executed', source_run_id: null },
          ] satisfies RunAttemptProjection[]} />
        </div>
        <div data-case="editable" style={{ height: 380, position: 'relative' }}>
          <EditableDagCanvas dagSpec={graph} onDagChange={noop} blocks={[]} sources={[]} isDiscoveryLoading={false} />
        </div>
        <div data-case="nested" style={{ height: 380 }}>
          <NestedWorkflowCanvas page={{ kind: 'static', graph, label: 'Nested' }} onSelectNode={noop} />
        </div>
      </> : mode === 'states' ? <StateFixtures />
        : mode === 'inspectors' ? <InspectorFixtures />
          : mode === 'authorization' ? <AuthorizationFixtures />
            : mode === 'authorization-results' ? <AuthorizationResultFixtures /> : <>
        <button className="btn-primary" onClick={() => setOpen(true)}>Open dialog</button>
        <button className="btn-secondary ml-2">Background action</button>
        <button className="btn-primary ml-2" disabled>Disabled action</button>
        <StateView scope="pane" kind="empty" icon={Folder} title="No results" description="Keep the existing compact heading size." />
        <WorkflowInputsForm workflowResetKey="fixture" inputs={[{ name: 'seed', type: 'control_value', required: true, description: 'A reproducible seed.', json_schema: { type: 'integer' } }]}
          values={{}} errors={{}} onChange={noop} />
        <WorkflowOutputsSummary outputs={['result']} />
        <div className="agent-prose"><h1>Agent heading one</h1><h2>Agent heading two</h2><h3>Agent heading three</h3><p>Body and <code>code</code> retain their own typography.</p></div>
        <InspectorDialogShell modal={false} showBackdrop={false} title="Standalone inspector" onClose={noop}><button>Standalone control</button></InspectorDialogShell>
      </>}
      <StandardDialog open={open} title="Dialog title" description="An existing dialog presentation." onClose={() => setOpen(false)} footer={<button className="btn-primary">Save</button>}>
        <input className="input mb-2" autoFocus aria-label="Draft" defaultValue="Unsaved draft" />
        <DialogSelect id="single" value={value} options={options} onChange={setValue} />
        <DialogMultiSelect id="multi" values={values} options={options} onChange={setValues} />
        <button className="btn-secondary mt-2" onClick={() => setNested(true)}>Add repository</button>
        {nested && <StandardDialog title="Repository" onClose={() => setNested(false)}><input className="input" aria-label="Repository name" autoFocus /></StandardDialog>}
      </StandardDialog>
    </main>
  </QueryClientProvider>
}
createRoot(document.getElementById('root')!).render(<MemoryRouter><Fixture /></MemoryRouter>)
