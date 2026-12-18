import { fireEvent, render, screen } from '@testing-library/react'
import { describe, expect, it, vi } from 'vitest'

import { LabPageTabs } from '../LabPageTabs'
import type { SessionSummary } from '@/types'

const activeSession: SessionSummary = {
  id: 'session-1',
  title: 'session-sable-cinder',
  created_by_user_id: 'user-1',
  status: 'idle',
  authoring_compute_pool_id: null,
  authoring_pool_version: 0,
  pending_directive_count: 0,
  open_transcript_id: null,
  active_runtime: null,
  created_at: '2026-06-20T00:00:00Z',
  last_activity: '2026-06-20T00:00:00Z',
}

function renderTabs(session: SessionSummary | null) {
  const onTabChange = vi.fn()
  render(
    <LabPageTabs
      activeTab="workspace"
      activeSession={session}
      sessionsLoading={false}
      showAgent={false}
      showSettings={false}
      onTabChange={onTabChange}
      onToggleSessionPanel={vi.fn()}
    />,
  )
  return { onTabChange }
}

describe('LabPageTabs', () => {
  it('opens Home when the active session pill is clicked', () => {
    const { onTabChange } = renderTabs(activeSession)

    const pill = screen.getByRole('button', { name: 'session-sable-cinder' })
    expect(pill).toHaveAttribute('title', 'session-sable-cinder')

    fireEvent.click(pill)

    expect(onTabChange).toHaveBeenCalledExactlyOnceWith('runs')
  })

  it('shows no session pill when no session is active', () => {
    renderTabs(null)

    expect(screen.queryByTitle('session-sable-cinder')).not.toBeInTheDocument()
    expect(screen.getByRole('button', { name: 'Toggle agent' })).toBeInTheDocument()
  })
})
