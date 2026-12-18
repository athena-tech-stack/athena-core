import { api } from './client'

export type ReferenceType = 'note' | 'session' | 'agent' | 'run' | 'artifact' | 'gate' | 'inspector'
export interface ReferenceTarget { type: ReferenceType; id: string }
export interface InspectorReferenceView { run_ids: string[] }
export type ReferenceRequest = { url: string } | { target: ReferenceTarget; view?: InspectorReferenceView }
export interface ReferenceLocation {
  lab_id: string
  target: ReferenceTarget
  view?: InspectorReferenceView
  url: string
  status: 'available' | 'deleted' | 'unavailable'
  label: string
  session_id: string | null
  run_id: string | null
  node_id: string | null
  attachment_id: string | null
}

export const referenceKeys = {
  lab: (lab: string) => ['references', lab] as const,
  request: (lab: string, request: ReferenceRequest) => [...referenceKeys.lab(lab), request] as const,
}
export const referencesApi = {
  resolve: (lab: string, request: ReferenceRequest) => api.post<ReferenceLocation>(`/labs/${lab}/references/resolve`, request),
}

/** Recognition only: the server owns parsing, view validation, and lab access. */
export function isReferenceUrl(href: string): boolean {
  try {
    const url = new URL(href)
    return url.origin === window.location.origin && /\/app\/labs\/[^/]+\/open\/[^/]+\/[^/]+$/.test(url.pathname)
  } catch { return false }
}
