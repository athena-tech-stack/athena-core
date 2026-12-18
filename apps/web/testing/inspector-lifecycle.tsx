import { useState } from 'react'
import { createRoot } from 'react-dom/client'
import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { useInspectorIframe } from '@/components/inspectors/InspectorIframe'
import { inspectorAuthorityRevision } from '@/inspectors/inspectorData'
import { RealTimeProvider } from '@/context/RealTimeContext'
import { inspectorSessionKeys } from '@/api/queryKeys'
import type { InspectorSessionBootstrap } from '@/types/inspector'
import '@/index.css'

const client = new QueryClient({ defaultOptions: { queries: { retry: false } } })
const key = inspectorSessionKeys.session(inspectorAuthorityRevision(), null, 'fixture-attachment', 'chart', ['fixture-run'])
function publish(revision: string) {
  client.setQueryData<InspectorSessionBootstrap>(key, {
    session_key: 'fixture-session', package_name: 'chart',
    bundle_url: `${location.origin}/testing/inspector-bundle/${revision}/dist/index.html`,
    inspector_origin: location.origin, asset_grant_renew_after_seconds: 600,
    runs: [{ id: 'fixture-run', name: 'Fixture run', run_number: 1, status: 'created', branch: 'main' }], inputs: {},
  })
}
publish('first')

export function Fixture() {
  const [status, setStatus] = useState('succeeded')
  const inspector = useInspectorIframe({
    inspectorId: 'fixture-inspector', packageName: 'chart', labId: 'fixture-lab',
    attachmentId: 'fixture-attachment', runIds: ['fixture-run'], buildStatus: status,
    buildError: status === 'failed' ? 'Fixture build failed' : null,
  })
  return <main>
    <button onClick={() => setStatus('building')}>Rebuild</button>
    <button onClick={() => setStatus('failed')}>Fail</button>
    <button onClick={() => { publish('second'); setStatus('succeeded') }}>Recover</button>
    <button onClick={() => publish('second')}>Unchanged</button>
    <span data-testid="readiness">{inspector.isReady ? 'ready' : 'loading'}</span>
    <section style={{ height: 400 }}>{inspector.element}</section>
  </main>
}

createRoot(document.getElementById('root')!).render(
  <QueryClientProvider client={client}><RealTimeProvider><Fixture /></RealTimeProvider></QueryClientProvider>,
)
