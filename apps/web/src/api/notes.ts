import { api } from './client'

import type { ReferenceTarget } from './references'

export interface NotePreview {
  id: string
  title: string
  body: string
  body_truncated: boolean
  namespace: string
  targets: ReferenceTarget[]
  updated_at: string
}
export interface Note extends Omit<NotePreview, 'body_truncated'> {
  lab_id: string
  revision: number
  created_by_user_id: string
  edited_by_user_id: string
  created_at: string
}
export interface SaveNoteInput {
  note_id?: string
  title: string
  body: string
  namespace?: string
}
export interface NotePage { notes: NotePreview[]; next_cursor: string | null }
export interface NoteGraphNode {
  id: string
  title: string
  namespace: string
}
export interface NoteGraph {
  nodes: NoteGraphNode[]
  edges: { source: string; target: string }[]
  partial: boolean
}
export const noteKeys = {
  lab: (lab: string) => ['notes', lab] as const,
  namespaces: (lab: string) => ['notes', lab, 'namespaces'] as const,
}
export const notesApi = {
  list: (lab: string, input: { query?: string; principal_user_id?: string; namespaces?: string[]; targets?: ReferenceTarget[]; cursor?: string; limit?: number; sort_by?: 'created' | 'updated'; order?: 'asc' | 'desc' }) =>
    api.post<NotePage>(`/v1/labs/${lab}/notes/list`, input),
  get: (lab: string, note_id: string) => api.post<{ note: Note }>(`/v1/labs/${lab}/notes/get`, { note_id }),
  save: (lab: string, input: SaveNoteInput) =>
    api.post<{ note: Note }>(`/v1/labs/${lab}/notes/save`, input),
  delete: (lab: string, note_id: string) =>
    api.post<{ note_id: string; deleted: boolean }>(`/v1/labs/${lab}/notes/delete`, { note_id }),
  graph: (lab: string, filters: { query?: string; principal_user_id?: string; namespaces?: string[] } = {}) => api.post<NoteGraph>(`/v1/labs/${lab}/notes/graph`, { limit: 200, ...filters }),
  namespaces: (lab: string) => api.get<{ namespaces: string[] }>(`/v1/labs/${lab}/notes/namespaces`),
  memoryAccess: (lab: string) => api.get<{ memory_access_disabled: boolean }>(`/v1/labs/${lab}/notes/memory-access`),
  setMemoryAccess: (lab: string, memory_access_disabled: boolean) => api.put<{ memory_access_disabled: boolean }>(`/v1/labs/${lab}/notes/memory-access`, { memory_access_disabled }),
}
