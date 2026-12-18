import { QueryClient } from '@tanstack/react-query'
import { describe, expect, it } from 'vitest'
import { referenceDestination, referenceDestinationPath } from '../referenceNavigation'
import type { ReferenceLocation, ReferenceType } from '@/api/references'

const resource = (type: ReferenceType): ReferenceLocation => ({ lab_id: 'lab', target: { type, id: 'object' }, url: `https://example.test/app/labs/lab/open/${type}/object`, status: 'available', label: 'Object', session_id: 'session', attachment_id: 'attachment', run_id: 'parent-run', node_id: null })

describe('shared browser and in-app resource navigation', () => {
  it('opens an ordinary Session on Home without selecting an Agent', async () => {
    const destination = await referenceDestination(resource('session'), new QueryClient())
    expect(destination).toEqual({ kind: 'session', target: { sessionId: 'session' } })
    const url = new URL(referenceDestinationPath('lab', destination)!, 'https://example.test')
    expect(url.pathname).toBe('/app/labs/lab')
    expect(url.searchParams.get('sessionId')).toBe('session')
    expect(url.searchParams.has('tab')).toBe(false)
    expect(url.searchParams.has('agentId')).toBe(false)
    expect(url.searchParams.has('runId')).toBe(false)
  })
  it('keeps a Session link on Home even when its location includes Run/node provenance', async () => {
    const destination = await referenceDestination({ ...resource('session'), node_id: 'controller-node' }, new QueryClient())
    expect(destination).toEqual({ kind: 'session', target: { sessionId: 'session' } })
    const params = new URL(referenceDestinationPath('lab', destination)!, 'https://example.test').searchParams
    expect([...params.entries()]).toEqual([['sessionId', 'session']])
  })
  it('opens an ordinary Agent in the sidebar, using Workspace only for external entry', async () => {
    const destination = await referenceDestination(resource('agent'), new QueryClient())
    expect(destination).toEqual({ kind: 'agent', target: { sessionId: 'session', agentId: 'object' } })
    const params = new URL(referenceDestinationPath('lab', destination)!, 'https://example.test').searchParams
    expect(params.get('tab')).toBe('workspace')
    expect(params.get('agentId')).toBe('object')
    expect(params.get('sessionId')).toBe('session')
  })
  it('retains the controller Run/node authority for an Agent across both entry paths', async () => {
    const destination = await referenceDestination({ ...resource('agent'), node_id: 'controller-node' }, new QueryClient())
    expect(destination).toEqual({ kind: 'agent', target: {
      sessionId: 'session', agentId: 'object', controller: { runId: 'parent-run', nodeId: 'controller-node' },
    } })
    const params = new URL(referenceDestinationPath('lab', destination)!, 'https://example.test').searchParams
    expect(params.get('tab')).toBe('runsView')
    expect(params.get('runId')).toBe('parent-run')
    expect(params.get('sessionContextRunId')).toBe('parent-run')
    expect(params.get('sessionContextNodeId')).toBe('controller-node')
  })
  it('opens the exact Inspector attachment with selected Runs in their authored order', async () => {
    const destination = await referenceDestination({ ...resource('inspector'), view: { run_ids: ['second', 'first'] } }, new QueryClient())
    const path = referenceDestinationPath('lab', destination)!
    const url = new URL(path, 'https://example.test')
    expect(destination.kind).toBe('run')
    expect(url.pathname).toBe('/app/labs/lab')
    expect(url.searchParams.get('tab')).toBe('runsView')
    expect(url.searchParams.get('runId')).toBe('second')
    expect(url.searchParams.get('inspectorId')).toBe('object')
    expect(url.searchParams.get('attachmentId')).toBe('attachment')
    expect(url.searchParams.get('sessionId')).toBe('session')
    expect(url.searchParams.get('runIds')).toBe('second,first')
  })
  it('retains the exact Gate selection while opening its parent Run', async () => {
    const destination = await referenceDestination(resource('gate'), new QueryClient())
    expect(destination).toEqual({ kind: 'run', id: 'parent-run', options: { targetLaunchSessionId: 'session', gateId: 'object' } })
    expect(referenceDestinationPath('lab', destination)).toContain('gateId=object')
  })
  it('rejects an Inspector link without Runs instead of opening a picker', async () => {
    await expect(referenceDestination(resource('inspector'), new QueryClient())).rejects.toThrow('selected Runs')
  })
  it.each(['deleted', 'unavailable'] as const)('never navigates a %s reference', async status => {
    const destination = await referenceDestination({ ...resource('run'), status }, new QueryClient())
    expect(destination).toEqual({ kind: 'unavailable' })
    expect(referenceDestinationPath('lab', destination)).toBeNull()
  })
})
