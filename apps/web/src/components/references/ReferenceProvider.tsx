import { useLayoutEffect, useState, type ReactNode } from 'react'
import { useMutation, useQueryClient } from '@tanstack/react-query'
import { Package } from 'lucide-react'
import { referenceKeys, referencesApi, type ReferenceRequest } from '@/api/references'
import { referenceDestination } from './referenceNavigation'
import { useArtifact, useArtifactLineage } from '@/api/hooks/overlays'
import { useSurfaceActive } from '@/context/SurfaceActivityContext'
import { ArtifactDetails } from '@/components/panels/ArtifactTree'
import StandardDialog from '@/components/ui/StandardDialog'
import StateView from '@/components/ui/StateView'
import { CenteredLoader } from '@athena/frontend/LoadingSpinner'
import type { AgentSurfaceTarget, Artifact, SessionSurfaceTarget } from '@/types'
import type { BeginSurfaceNavigation, RunOpenOptions } from '@/pages/lab/runsViewSurface'
import { ReferenceContext, type ReferenceOpenRequest } from './ReferenceContext'

/** Each surface shares the same resolver, navigation, and interaction lifetime. */
export function ReferenceProvider({ labId, onOpenRun, onOpenNote, onOpenAgent, onOpenSession, beginNavigation, resetKey, children }: {
  labId: string
  onOpenRun: (runId: string, options?: RunOpenOptions) => void
  onOpenNote: (noteId: string) => void
  onOpenAgent: (target: AgentSurfaceTarget) => void
  onOpenSession: (target: SessionSurfaceTarget) => void
  beginNavigation: BeginSurfaceNavigation
  resetKey?: unknown
  children: ReactNode
}) {
  const active = useSurfaceActive()
  const cache = useQueryClient()
  const [artifact, setArtifact] = useState<Artifact | null>(null)
  const resolve = useMutation({ mutationFn: async ({ request }: ReferenceOpenRequest) => {
    const location = await referencesApi.resolve(labId, request)
    cache.setQueryData(referenceKeys.request(labId, request), location)
    return referenceDestination(location, cache)
  } })
  const reset = resolve.reset
  useLayoutEffect(() => {
    reset()
    setArtifact(null)
    return reset
  }, [active, labId, resetKey, reset])
  const open = (request: ReferenceRequest, linkId?: string) => {
    const complete = beginNavigation()
    resolve.mutate({ request, linkId }, { onSuccess: destination => complete(() => {
      switch (destination.kind) {
        case 'unavailable': break
        case 'note': onOpenNote(destination.id); break
        case 'artifact': setArtifact(destination.artifact); break
        case 'run': onOpenRun(destination.id, destination.options); break
        case 'agent': onOpenAgent(destination.target); break
        case 'session': onOpenSession(destination.target); break
      }
    }) })
  }
  return <ReferenceContext.Provider value={{ labId, open, error: resolve.error, failedRequest: resolve.error ? resolve.variables : undefined, pendingRequest: resolve.isPending ? resolve.variables : undefined }}>
    {children}
    {artifact && <ReferenceArtifactDialog key={artifact.id} initialArtifact={artifact} onClose={() => { reset(); setArtifact(null) }} onOpenArtifact={id => open({ target: { type: 'artifact', id } })} />}
  </ReferenceContext.Provider>
}

export function ReferenceArtifactDialog({ initialArtifact, onClose, onOpenArtifact }: { initialArtifact: Artifact; onClose: () => void; onOpenArtifact: (artifactId: string) => void }) {
  const [artifactId, setArtifactId] = useState(initialArtifact.id)
  const query = useArtifact(artifactId)
  const artifact = query.data ?? (artifactId === initialArtifact.id ? initialArtifact : undefined)
  const lineage = useArtifactLineage(artifactId)
  return <StandardDialog title="Artifact" icon={<Package className="h-4 w-4 text-green-400" />} tone="success" size="lg" onClose={onClose}>
    {artifact ? <ArtifactDetails artifact={artifact} inputs={lineage.data?.inputs ?? []} outputs={lineage.data?.outputs ?? []} lineageAvailability={lineage.data?.availability} lineageLoading={lineage.isLoading} lineageError={lineage.isError} downloadError={null} onSelectArtifact={setArtifactId} onRetryLineage={() => lineage.refetch()} currentRunId="" onNavigateToRun={(_runId, id) => { if (id) { onClose(); onOpenArtifact(id) } }} /> : query.isError ? <StateView scope="section" tone="error" title="Unable to load artifact" onRetry={() => query.refetch()} /> : <CenteredLoader label="Loading artifact" className="py-8" />}
  </StandardDialog>
}
