import { fireEvent, render, screen, waitFor } from '@testing-library/react'
import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { MemoryRouter } from 'react-router-dom'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'

import { api } from '@/api/client'
import { LabPageTabs } from '@/pages/lab/LabPageTabs'
import type { Lab } from '@/types'
import { LabSettingsPanel } from '../LabSettingsPanel'
import { labSettingsSections } from '../labSettingsSections'

const noSettings: Lab['capabilities'] = {
  can_manage_sessions: false,
  can_manage_notes: false,
  can_update_lab: false,
  can_delete_lab: false,
  can_view_access: false,
  can_view_roles: false,
  can_view_api_credentials: false,
  can_manage_access: false,
  can_manage_roles: false,
  can_manage_api_credentials: false,
}

const lab: Lab = {
  id: 'lab-1', team_id: 'team-1', name: 'Research', description: null,
  creator_id: 'creator', default_branch: 'main', created_at: '2026-11-01T00:00:00Z',
  daemon_status: 'disconnected', capabilities: noSettings,
}

function renderSettings(capabilities: Partial<Lab['capabilities']>) {
  const queryClient = new QueryClient({ defaultOptions: { queries: { retry: false } } })
  function content(next: Partial<Lab['capabilities']>) {
    const currentLab = { ...lab, capabilities: { ...noSettings, ...next } }
    return (
      <QueryClientProvider client={queryClient}>
        <MemoryRouter>
          <LabPageTabs activeTab="settings" activeSession={null} sessionsLoading={false}
            showAgent={false} showSettings={Object.values(labSettingsSections(currentLab.capabilities)).some(Boolean)}
            onTabChange={vi.fn()} onToggleSessionPanel={vi.fn()} />
          <LabSettingsPanel lab={currentLab} />
        </MemoryRouter>
      </QueryClientProvider>
    )
  }
  const result = render(content(capabilities))
  return { queryClient, rerender: (next: Partial<Lab['capabilities']>) => result.rerender(content(next)) }
}

beforeEach(() => {
  vi.spyOn(api, 'get').mockImplementation(async (path) => {
    if (path.endsWith('/roles')) return {
      built_in_roles: [], custom_roles: [], action_catalog: [],
    }
    if (path.endsWith('/access')) return {
      lab_id: lab.id, team_id: lab.team_id,
      default_team_role: { kind: 'custom', role_id: 'auditor' },
      default_team_role_name: 'Auditor', explicit_members: [], team_members: [],
    }
    if (path.endsWith('/api-credentials')) return { credentials: [] }
    throw new Error(`Unexpected settings request: ${path}`)
  })
  vi.spyOn(api, 'patch').mockResolvedValue(lab)
})

afterEach(() => vi.restoreAllMocks())

describe('Lab settings permissions', () => {
  it('lets an Editor edit General without loading administrative sections', async () => {
    renderSettings({ can_update_lab: true })
    expect(screen.getByRole('button', { name: 'Settings' })).toBeInTheDocument()
    expect(screen.getByRole('region', { name: 'Lab details' })).toBeInTheDocument()
    expect(screen.queryByRole('region', { name: 'Access' })).not.toBeInTheDocument()
    expect(screen.queryByRole('region', { name: 'Roles' })).not.toBeInTheDocument()
    expect(screen.queryByRole('region', { name: 'API keys' })).not.toBeInTheDocument()
    expect(screen.queryByRole('region', { name: 'Delete lab' })).not.toBeInTheDocument()
    fireEvent.change(screen.getByLabelText('Lab name'), { target: { value: 'Updated research' } })
    fireEvent.click(screen.getByRole('button', { name: 'Save changes' }))
    await waitFor(() => expect(api.patch).toHaveBeenCalledWith('/v1/labs/lab-1', {
      name: 'Updated research', description: null,
    }))
    expect(api.get).not.toHaveBeenCalled()
  })

  it('hides Settings entirely when no section is available', () => {
    renderSettings({})
    expect(screen.queryByRole('button', { name: 'Settings' })).not.toBeInTheDocument()
    expect(screen.queryByRole('region')).not.toBeInTheDocument()
    expect(api.get).not.toHaveBeenCalled()
  })

  it('shows read-only access without fetching the role or credential catalogs', async () => {
    renderSettings({ can_view_access: true })
    expect(screen.getByRole('button', { name: 'Settings' })).toBeInTheDocument()
    expect(await screen.findByText('Auditor')).toBeInTheDocument()
    expect(screen.queryByRole('button', { name: 'Add member' })).not.toBeInTheDocument()
    expect(screen.queryByRole('combobox')).not.toBeInTheDocument()
    expect(api.get).toHaveBeenCalledExactlyOnceWith('/labs/lab-1/access')
  })

  it('shows the role catalog without role mutation controls for a reader', async () => {
    renderSettings({ can_view_roles: true })
    expect(await screen.findByText('Roles')).toBeInTheDocument()
    expect(screen.queryByRole('button', { name: 'Create role' })).not.toBeInTheDocument()
    expect(api.get).toHaveBeenCalledExactlyOnceWith('/labs/lab-1/roles')
  })

  it('loads only API and MCP metadata for a credential reader', async () => {
    renderSettings({ can_view_api_credentials: true })
    expect(await screen.findByText('No active API keys')).toBeInTheDocument()
    expect(await screen.findByText('No active MCP connections')).toBeInTheDocument()
    expect(screen.queryByRole('button', { name: 'New key' })).not.toBeInTheDocument()
    expect(screen.queryByRole('button', { name: 'New connection' })).not.toBeInTheDocument()
    expect(api.get).toHaveBeenCalledTimes(2)
    expect(api.get).toHaveBeenCalledWith('/labs/lab-1/api-credentials', { kind: 'lab_api_key' })
    expect(api.get).toHaveBeenCalledWith('/labs/lab-1/api-credentials', { kind: 'lab_mcp' })
  })

  it('removes administrative sections and stops their queries when access is revoked', async () => {
    const admin = Object.fromEntries(Object.keys(noSettings).map(key => [key, true]))
    const view = renderSettings(admin)
    expect(await screen.findByText('No active API keys')).toBeInTheDocument()
    expect(await screen.findByRole('button', { name: 'Create role' })).toBeInTheDocument()
    expect(screen.getByRole('region', { name: 'Delete lab' })).toBeInTheDocument()
    view.rerender({ can_update_lab: true })
    vi.mocked(api.get).mockClear()
    await view.queryClient.invalidateQueries()
    expect(screen.getByRole('region', { name: 'Lab details' })).toBeInTheDocument()
    for (const name of ['Access', 'Roles', 'API keys', 'MCP connections', 'Delete lab']) {
      expect(screen.queryByRole('region', { name })).not.toBeInTheDocument()
    }
    expect(api.get).not.toHaveBeenCalled()
  })
})
