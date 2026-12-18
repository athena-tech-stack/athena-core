import type { QueryClient } from '@tanstack/react-query'
import type { ReferenceLocation } from '@/api/references'
import { artifactQueryOptions } from '@/api/hooks/overlays'
import { runQueryOptions } from '@/api/hooks/runs'
import type { AgentSurfaceTarget, Artifact, SessionSurfaceTarget } from '@/types'
import type { RunOpenOptions } from '@/pages/lab/runsViewSurface'

export type ReferenceDestination =
  | { kind: 'unavailable' }
  | { kind: 'note'; id: string }
  | { kind: 'run'; id: string; options: RunOpenOptions }
  | { kind: 'artifact'; artifact: Artifact }
  | { kind: 'agent'; target: AgentSurfaceTarget }
  | { kind: 'session'; target: SessionSurfaceTarget }

/** Both in-app clicks and external browser entry use this presentation decision. */
export async function referenceDestination(location: ReferenceLocation, cache: QueryClient): Promise<ReferenceDestination> {
  if (location.status !== 'available') return { kind: 'unavailable' }
  const { target } = location
  if (target.type === 'note') return { kind: 'note', id: target.id }
  if (target.type === 'artifact') {
    const artifact = await cache.fetchQuery(artifactQueryOptions(target.id))
    if (artifact.source_state === 'available' && artifact.run_id) {
      const run = await cache.fetchQuery(runQueryOptions(artifact.run_id))
      return { kind: 'run', id: run.id, options: { targetLaunchSessionId: run.launch_session_id, artifactId: artifact.id } }
    }
    return { kind: 'artifact', artifact }
  }
  if (target.type === 'run' || target.type === 'gate') {
    return { kind: 'run', id: location.run_id!, options: { targetLaunchSessionId: location.session_id, ...(target.type === 'gate' ? { gateId: target.id } : {}) } }
  }
  if (target.type === 'inspector') {
    const runIds = location.view?.run_ids
    if (!runIds?.length || !location.attachment_id || !location.session_id) throw new Error('Inspector links require selected Runs and their owning attachment')
    return { kind: 'run', id: runIds[0], options: {
      sessionId: location.session_id,
      inspector: { id: target.id, attachmentId: location.attachment_id, runIds },
    } }
  }
  if (target.type === 'agent') return { kind: 'agent', target: {
    sessionId: location.session_id!,
    agentId: target.id,
    ...(location.run_id && location.node_id ? { controller: { runId: location.run_id, nodeId: location.node_id } } : {}),
  } }
  return { kind: 'session', target: { sessionId: location.session_id! } }
}

export function referenceDestinationPath(labId: string, destination: ReferenceDestination): string | null {
  const params = new URLSearchParams()
  if (destination.kind === 'note') {
    params.set('tab', 'notes'); params.set('noteId', destination.id)
  } else if (destination.kind === 'agent' || destination.kind === 'session') {
    const { sessionId } = destination.target
    const controller = destination.kind === 'agent' ? destination.target.controller : undefined
    if (controller) params.set('tab', 'runsView')
    else if (destination.kind === 'agent') params.set('tab', 'workspace')
    params.set('sessionId', sessionId)
    if (destination.kind === 'agent') params.set('agentId', destination.target.agentId)
    if (controller) {
      params.set('runId', controller.runId); params.set('runFilter', 'all')
      params.set('sessionContextRunId', controller.runId); params.set('sessionContextNodeId', controller.nodeId)
    }
  } else if (destination.kind === 'run') {
    params.set('tab', 'runsView'); params.set('runId', destination.id); params.set('runFilter', 'all')
    if (destination.options.artifactId) params.set('artifactId', destination.options.artifactId)
    if (destination.options.gateId) params.set('gateId', destination.options.gateId)
    if (destination.options.sessionId) params.set('sessionId', destination.options.sessionId)
    if (destination.options.inspector) {
      params.set('inspectorId', destination.options.inspector.id)
      params.set('attachmentId', destination.options.inspector.attachmentId)
      params.set('runIds', destination.options.inspector.runIds.join(','))
    }
  } else return null
  return `/app/labs/${labId}?${params}`
}
