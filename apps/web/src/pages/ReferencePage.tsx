import { useEffect, useState } from 'react'
import { useQuery, useQueryClient } from '@tanstack/react-query'
import { useLocation, useNavigate, useParams } from 'react-router-dom'
import { referenceKeys, referencesApi } from '@/api/references'
import { referenceDestination, referenceDestinationPath } from '@/components/references/referenceNavigation'
import { ReferenceArtifactDialog } from '@/components/references/ReferenceProvider'
import StateView from '@/components/ui/StateView'
import { CenteredLoader } from '@athena/frontend/LoadingSpinner'
import type { Artifact } from '@/types'

/** Authentication precedes resolution; the URL lab establishes external context. */
export default function ReferencePage() {
  const { labId = '' } = useParams()
  const route = useLocation()
  const navigate = useNavigate()
  const cache = useQueryClient()
  const [artifact, setArtifact] = useState<Artifact | null>(null)
  const [error, setError] = useState<unknown>(null)
  const [attempt, setAttempt] = useState(0)
  const url = new URL(`${route.pathname}${route.search}${route.hash}`, window.location.origin).href
  const request = { url }
  const reference = useQuery({ queryKey: referenceKeys.request(labId, request), queryFn: () => referencesApi.resolve(labId, request), retry: false })
  useEffect(() => {
    if (!reference.data || reference.data.status !== 'available') return
    let current = true
    void referenceDestination(reference.data, cache).then(destination => {
      if (!current) return
      const path = referenceDestinationPath(labId, destination)
      if (path) navigate(path, { replace: true })
      else if (destination.kind === 'artifact') setArtifact(destination.artifact)
    }).catch(reason => { if (current) setError(reason) })
    return () => { current = false }
  }, [attempt, cache, labId, navigate, reference.data])
  const close = () => navigate(`/app/labs/${labId}`, { replace: true })
  if (artifact) return <ReferenceArtifactDialog initialArtifact={artifact} onClose={close} onOpenArtifact={id => {
    void referencesApi.resolve(labId, { target: { type: 'artifact', id } }).then(result => { window.location.assign(result.url) }).catch(setError)
  }} />
  if (reference.error || error) return <StateView scope="page" tone="error" title="Unable to open link" onRetry={() => { setError(null); setAttempt(value => value + 1); return reference.refetch() }} />
  if (reference.data?.status === 'deleted') return <StateView scope="page" title="Deleted" description="This reference points to a deleted object." />
  if (reference.data?.status === 'unavailable') return <StateView scope="page" title="Unavailable" description="This object or view is unavailable in this lab or to your account." />
  return <CenteredLoader label="Opening link" className="min-h-64" />
}
