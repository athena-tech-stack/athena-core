import { describe, expect, it } from 'vitest'

import type { SessionSummary } from '@/types'
import {
  resolveRunsViewSurfaceSelection,
} from '../runsViewSurface'

const activeSession: SessionSummary = {
  id: 'session-1',
  title: 'Research lane',
  created_by_user_id: 'user-1',
  status: 'idle',
  authoring_compute_pool_id: null,
  authoring_pool_version: 0,
  pending_directive_count: 0,
  open_transcript_id: null,
  active_runtime: null,
  created_at: '2026-03-11T00:00:00Z',
  last_activity: '2026-03-11T00:00:00Z',
}

describe('runs view surface projection', () => {
  it('projects the active session identity', () => {
    expect(resolveRunsViewSurfaceSelection(activeSession)).toEqual({
      sessionId: activeSession.id,
    })
  })

  it('projects an absent session identity', () => {
    expect(resolveRunsViewSurfaceSelection(null)).toEqual({
      sessionId: null,
    })
  })

})
