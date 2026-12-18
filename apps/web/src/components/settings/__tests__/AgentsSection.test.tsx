import { beforeEach, describe, expect, it, vi } from 'vitest'
import { render, screen, within } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { MemoryRouter } from 'react-router-dom'

import AgentsSection from '../AgentsSection'
import type { InferenceConnection, TeamModel } from '@/types'

const mockCreateConnection = vi.fn()
const mockUpdateConnection = vi.fn()
const mockDeleteConnection = vi.fn()
const mockCreateModel = vi.fn()
const mockUpdateModel = vi.fn()
const mockDeleteModel = vi.fn()
const mockRefetchModels = vi.fn()
const mockRefetchConnections = vi.fn()
const mockRefetchUser = vi.fn()

const catalogModels: TeamModel[] = [{
  id: 'model-claude',
  model_key: 'claude-opus-5',
  name: 'claude-opus-5',
  label: 'Claude Opus 5',
  description: 'A capable reasoning model.',
  context_window_tokens: 200000,
  auto_compact_input_tokens: 180000,
  scope: 'installation',
  provenance: 'manifest',
  routes: [{
    id: 'route-athena-claude',
    display_label: 'Claude Opus 5 · Athena Anthropic',
    thinking_options: [],
    selectable: true,
    unavailable_reason: null,
    connection: {
      id: 'connection-athena',
      name: 'Athena Anthropic',
      scope: 'installation',
    },
  }, {
    id: 'route-acme-claude',
    display_label: 'Claude Opus 5 · Acme Anthropic',
    thinking_options: [{ effort: 'high' }],
    selectable: true,
    unavailable_reason: null,
    connection: {
      id: 'connection-acme',
      name: 'Acme Anthropic',
      scope: 'team',
    },
  }],
}, {
  id: 'model-kimi',
  model_key: 'kimi-k2.5',
  name: 'kimi-k2.5',
  label: 'Kimi K2.5',
  description: 'A second selectable model.',
  context_window_tokens: 256000,
  auto_compact_input_tokens: 230000,
  scope: 'installation',
  provenance: 'manifest',
  routes: [],
}]

const teamModel: TeamModel = {
  id: 'model-qwen',
  model_key: 'qwen-cruyff',
  name: 'qwen-cruyff',
  label: 'Qwen Cruyff',
  description: 'A team model.',
  context_window_tokens: 131072,
  auto_compact_input_tokens: 100000,
  scope: 'team',
  provenance: 'team',
  routes: [],
}

const connections: InferenceConnection[] = [{
  id: 'connection-athena',
  name: 'Athena Anthropic',
  scope: 'installation',
  auth_mode: 'api_key_header',
  auth_header_name: 'x-api-key',
  credential_configured: true,
  is_active: true,
  last_used_at: null,
  read_only: true,
  routes: [{
    id: 'route-athena-claude',
    model: {
      id: 'model-claude',
      model_key: 'claude-opus-5',
      label: 'Claude Opus 5',
    },
    adapter: 'anthropic_messages',
    thinking_options: [],
  }],
}, {
  id: 'connection-acme',
  name: 'Acme Anthropic',
  scope: 'team',
  endpoint_url: 'https://proxy.acme.test/v1/messages',
  auth_mode: 'api_key_header',
  auth_header_name: 'x-api-key',
  credential_configured: true,
  is_active: true,
  last_used_at: '2026-08-05T00:00:00Z',
  read_only: false,
  routes: [{
    id: 'route-acme-claude',
    model: {
      id: 'model-claude',
      model_key: 'claude-opus-5',
      label: 'Claude Opus 5',
    },
    adapter: 'anthropic_messages',
    thinking_options: [{ effort: 'high' }],
  }],
}]

let mockModelsReturn: {
  data: { models: TeamModel[] } | undefined
  isLoading: boolean
  error: Error | null
  refetch: typeof mockRefetchModels
} = {
  data: { models: catalogModels },
  isLoading: false,
  error: null,
  refetch: mockRefetchModels,
}
let mockConnectionsReturn: {
  data: { connections: InferenceConnection[] } | undefined
  isLoading: boolean
  error: Error | null
  refetch: typeof mockRefetchConnections
} = {
  data: { connections },
  isLoading: false,
  error: null,
  refetch: mockRefetchConnections,
}
let mockCurrentUserReturn: {
  data: { selected_team_id: string | null } | undefined
  isError: boolean
  refetch: typeof mockRefetchUser
} = {
  data: { selected_team_id: 'team-1' },
  isError: false,
  refetch: mockRefetchUser,
}

vi.mock('@/api/hooks', () => ({
  useCurrentUser: () => mockCurrentUserReturn,
  useMyTeams: () => ({
    data: [{
      id: 'team-1',
      is_selected: true,
      capabilities: {
        can_view_api_credentials: true,
        can_manage_api_credentials: true,
      },
    }],
    isLoading: false,
    isError: false,
  }),
  useTeamModels: () => mockModelsReturn,
  useInferenceConnections: () => mockConnectionsReturn,
  useCreateInferenceConnection: () => ({
    mutateAsync: mockCreateConnection,
    isPending: false,
  }),
  useUpdateInferenceConnectionRoutes: () => ({
    mutateAsync: mockUpdateConnection,
    isPending: false,
  }),
  useDeleteInferenceConnection: () => ({
    mutateAsync: mockDeleteConnection,
    isPending: false,
  }),
  useCreateTeamModel: () => ({ mutateAsync: mockCreateModel, isPending: false }),
  useUpdateTeamModel: () => ({ mutateAsync: mockUpdateModel, isPending: false }),
  useDeleteTeamModel: () => ({ mutateAsync: mockDeleteModel, isPending: false }),
}))

function renderSection(initialEntry = '/app/settings?tab=developer') {
  return render(
    <MemoryRouter initialEntries={[initialEntry]}>
      <AgentsSection />
    </MemoryRouter>,
  )
}

describe('AgentsSection', () => {
  beforeEach(() => {
    vi.clearAllMocks()
    mockCreateConnection.mockResolvedValue({})
    mockUpdateConnection.mockResolvedValue({})
    mockDeleteConnection.mockResolvedValue(undefined)
    mockCreateModel.mockResolvedValue({})
    mockUpdateModel.mockResolvedValue({})
    mockDeleteModel.mockResolvedValue(undefined)
    mockRefetchModels.mockResolvedValue({})
    mockRefetchConnections.mockResolvedValue({})
    mockRefetchUser.mockResolvedValue({})
    mockCurrentUserReturn = {
      data: { selected_team_id: 'team-1' },
      isError: false,
      refetch: mockRefetchUser,
    }
    mockModelsReturn = {
      data: { models: catalogModels },
      isLoading: false,
      error: null,
      refetch: mockRefetchModels,
    }
    mockConnectionsReturn = {
      data: { connections },
      isLoading: false,
      error: null,
      refetch: mockRefetchConnections,
    }
  })

  it('moves focus without activating another settings panel', async () => {
    const user = userEvent.setup()
    renderSection()
    const models = screen.getByRole('tab', { name: 'Models' })
    models.focus()
    await user.keyboard('{ArrowRight}')
    expect(screen.getByRole('tab', { name: 'Connections' })).toHaveFocus()
    expect(models).toHaveAttribute('aria-selected', 'true')
    expect(screen.getByRole('tabpanel')).toHaveAccessibleName('Models')
    expect(screen.queryByRole('button', { name: 'Edit connection Acme Anthropic' })).not.toBeInTheDocument()
    await user.keyboard(' ')
    expect(screen.getByRole('tabpanel')).toHaveAccessibleName('Connections')
    expect(screen.getByRole('button', { name: 'Edit connection Acme Anthropic' })).toBeInTheDocument()
  })

  it('shows the model catalog and every available connection', () => {
    renderSection()

    expect(screen.getByRole('tab', { name: 'Models' })).toHaveAttribute('aria-selected', 'true')
    expect(screen.getByText(
      'Models define the model identities your team can use across Athena.',
    )).toBeInTheDocument()
    expect(screen.getByText('Claude Opus 5')).toBeInTheDocument()
    expect(screen.queryByText('Platform')).not.toBeInTheDocument()
    expect(screen.queryByTitle('Available across this Athena installation.')).not.toBeInTheDocument()
    expect(screen.getByText('claude-opus-5')).toBeInTheDocument()
    expect(screen.getByText(/Athena Anthropic · Acme Anthropic/)).toBeInTheDocument()
    expect(screen.queryByText('No connection')).not.toBeInTheDocument()
  })

  it('waits for team scope instead of projecting empty model collections', () => {
    mockCurrentUserReturn = {
      data: undefined,
      isError: false,
      refetch: mockRefetchUser,
    }
    mockModelsReturn = {
      data: undefined,
      isLoading: false,
      error: null,
      refetch: mockRefetchModels,
    }

    renderSection()

    expect(screen.getByRole('status', { name: 'Loading' })).toBeInTheDocument()
    expect(screen.queryByText('Loading models...')).not.toBeInTheDocument()
    expect(screen.queryByText('No models are configured.')).not.toBeInTheDocument()
  })

  it('retries the account read that owns model team scope', async () => {
    const user = userEvent.setup()
    mockCurrentUserReturn = {
      data: undefined,
      isError: true,
      refetch: mockRefetchUser,
    }

    renderSection()

    expect(screen.getByText('Unable to load account.')).toBeInTheDocument()
    await user.click(screen.getByRole('button', { name: 'Retry' }))
    expect(mockRefetchUser).toHaveBeenCalledOnce()
  })

  it('keeps cached models and connections visible through background refresh failures', async () => {
    const user = userEvent.setup()
    mockModelsReturn = {
      ...mockModelsReturn,
      error: new Error('model refresh failed'),
    }
    mockConnectionsReturn = {
      ...mockConnectionsReturn,
      error: new Error('connection refresh failed'),
    }

    renderSection()

    expect(screen.getByText('Claude Opus 5')).toBeInTheDocument()
    expect(screen.queryByText('Failed to load the model catalog.')).not.toBeInTheDocument()

    await user.click(screen.getByRole('tab', { name: 'Connections' }))
    expect(screen.getByText('Acme Anthropic')).toBeInTheDocument()
    expect(screen.queryByText('Failed to load inference connections.')).not.toBeInTheDocument()
  })

  it('uses the compact retry state only when a collection has no snapshot', async () => {
    const user = userEvent.setup()
    mockModelsReturn = {
      data: undefined,
      isLoading: false,
      error: new Error('initial model load failed'),
      refetch: mockRefetchModels,
    }

    renderSection()

    expect(screen.getByText('Failed to load the model catalog.')).toBeInTheDocument()
    await user.click(screen.getByRole('button', { name: 'Retry' }))
    expect(mockRefetchModels).toHaveBeenCalledOnce()
  })

  it('keeps installation connections non-editable', async () => {
    const user = userEvent.setup()
    renderSection()

    await user.click(screen.getByRole('tab', { name: 'Connections' }))

    expect(screen.getByText('1 model')).toBeInTheDocument()
    expect(screen.getByText(/x-api-key · 1 model/)).toBeInTheDocument()
    expect(screen.queryByText('https://api.anthropic.com/v1/messages')).not.toBeInTheDocument()
    expect(screen.getByText('https://proxy.acme.test/v1/messages')).toBeInTheDocument()
    expect(screen.queryByRole('button', { name: 'Edit connection Athena Anthropic' })).not.toBeInTheDocument()
    expect(screen.queryByRole('button', { name: 'Delete connection Athena Anthropic' })).not.toBeInTheDocument()
    expect(screen.getByRole('button', { name: 'Edit connection Acme Anthropic' })).toBeInTheDocument()
    expect(screen.getByRole('button', { name: 'Delete connection Acme Anthropic' })).toBeInTheDocument()
  })

  it('atomically creates one endpoint with multiple model routes and one credential', async () => {
    const user = userEvent.setup()
    renderSection()

    await user.click(screen.getByRole('tab', { name: 'Connections' }))
    await user.click(screen.getByRole('button', { name: 'Add connection' }))
    const dialog = screen.getByRole('dialog', { name: 'Add connection' })
    expect(within(dialog).getByText(/Write only/)).toBeInTheDocument()
    expect(within(dialog).getByText(
      'Permanent team identifier used by workflows. It cannot be renamed or reused.',
    )).toBeInTheDocument()

    await user.click(within(dialog).getByLabelText('Models'))
    await user.click(screen.getByRole('option', { name: /Claude Opus 5/ }))
    await user.click(screen.getByRole('option', { name: /Kimi K2.5/ }))
    expect(within(dialog).getByText(
      'Choose the Athena models this connection can serve. Model identity is shared across connections.',
    )).toBeInTheDocument()
    await user.click(within(dialog).getByLabelText('Protocol'))
    await user.click(screen.getByRole('option', { name: 'Anthropic Messages' }))

    await user.type(within(dialog).getByRole('textbox', { name: 'Claude Opus 5' }), ' low, high ')
    await user.click(within(dialog).getByLabelText('Thinking control for Kimi K2.5'))
    await user.click(screen.getByRole('option', { name: 'Token budget' }))
    const budgets = within(dialog).getByRole('textbox', { name: 'Kimi K2.5' })
    await user.type(budgets, '4096, 5')
    expect(budgets).toBeInvalid()
    await user.type(budgets, '120')
    expect(budgets).toBeValid()

    await user.type(within(dialog).getByLabelText('Name'), 'Acme Kimi')
    await user.type(within(dialog).getByLabelText('Endpoint URL'), 'https://kimi.acme.test/v1')
    await user.type(within(dialog).getByLabelText('Credential'), 'secret-token')
    await user.click(within(dialog).getByRole('button', { name: 'Add connection' }))

    expect(mockCreateConnection).toHaveBeenCalledWith({
      name: 'Acme Kimi',
      endpoint_url: 'https://kimi.acme.test/v1',
      auth_mode: 'bearer',
      credential: 'secret-token',
      routes: [{
        model_id: 'model-claude',
        adapter: 'anthropic_messages',
        thinking_options: [{ effort: 'low' }, { effort: 'high' }],
      }, {
        model_id: 'model-kimi',
        adapter: 'anthropic_messages',
        thinking_options: [{ budget_tokens: 4096 }, { budget_tokens: 5120 }],
      }],
    })
  })

  it('labels only platform-owned models in the connection model picker', async () => {
    const user = userEvent.setup()
    mockModelsReturn = {
      ...mockModelsReturn,
      data: { models: [...catalogModels, teamModel] },
    }
    renderSection()

    await user.click(screen.getByRole('tab', { name: 'Connections' }))
    await user.click(screen.getByRole('button', { name: 'Add connection' }))
    const dialog = screen.getByRole('dialog', { name: 'Add connection' })
    await user.click(within(dialog).getByLabelText('Models'))
    const listbox = screen.getByRole('listbox')

    expect(within(listbox).getAllByText('Platform')).toHaveLength(2)
    expect(within(listbox).queryByText('Team')).not.toBeInTheDocument()
    expect(within(listbox).getByRole('option', { name: 'Qwen Cruyff' })).toBeInTheDocument()
  })

  it('omits credential fields for an unauthenticated connection', async () => {
    const user = userEvent.setup()
    renderSection()

    await user.click(screen.getByRole('tab', { name: 'Connections' }))
    await user.click(screen.getByRole('button', { name: 'Add connection' }))
    const dialog = screen.getByRole('dialog', { name: 'Add connection' })
    await user.click(within(dialog).getByLabelText('Models'))
    await user.click(screen.getByRole('option', { name: /Claude Opus 5/ }))
    await user.click(within(dialog).getByLabelText('Protocol'))
    await user.click(screen.getByRole('option', { name: 'OpenAI Chat Completions' }))
    expect(within(dialog).queryByLabelText('Thinking control for Claude Opus 5')).not.toBeInTheDocument()
    await user.type(within(dialog).getByLabelText('Name'), 'Local Ollama')
    await user.type(within(dialog).getByLabelText('Endpoint URL'), 'http://ollama:11434/v1')
    await user.click(within(dialog).getByLabelText('Authentication'))
    await user.click(screen.getByRole('option', { name: 'No authentication' }))

    expect(within(dialog).queryByLabelText('Credential')).not.toBeInTheDocument()
    await user.click(within(dialog).getByRole('button', { name: 'Add connection' }))

    expect(mockCreateConnection).toHaveBeenCalledWith({
      name: 'Local Ollama',
      endpoint_url: 'http://ollama:11434/v1',
      auth_mode: 'none',
      routes: [{
        model_id: 'model-claude',
        adapter: 'openai_chat_completions',
      }],
    })
  })

  it('edits only the active route set for a team connection', async () => {
    const user = userEvent.setup()
    renderSection()

    await user.click(screen.getByRole('tab', { name: 'Connections' }))
    await user.click(screen.getByRole('button', { name: 'Edit connection Acme Anthropic' }))
    const dialog = screen.getByRole('dialog', { name: 'Edit models for Acme Anthropic' })
    expect(within(dialog).queryByLabelText('Credential')).not.toBeInTheDocument()
    expect(within(dialog).queryByLabelText('Endpoint URL')).not.toBeInTheDocument()
    const efforts = within(dialog).getByRole('textbox', { name: 'Claude Opus 5' })
    expect(efforts).toHaveValue('high')
    await user.clear(efforts)

    await user.click(within(dialog).getByLabelText('Models'))
    await user.click(screen.getByRole('option', { name: /Kimi K2.5/ }))
    await user.click(within(dialog).getByRole('button', { name: 'Save models' }))

    expect(mockUpdateConnection).toHaveBeenCalledWith({
      connectionId: 'connection-acme',
      request: {
        routes: [{
          model_id: 'model-claude',
          adapter: 'anthropic_messages',
          thinking_options: [],
        }, {
          model_id: 'model-kimi',
          adapter: 'anthropic_messages',
        }],
      },
    })
  })

  it('deletes one exact team connection after confirmation', async () => {
    const user = userEvent.setup()
    renderSection()

    await user.click(screen.getByRole('tab', { name: 'Connections' }))
    await user.click(screen.getByRole('button', { name: 'Delete connection Acme Anthropic' }))
    const dialog = screen.getByRole('alertdialog', { name: 'Delete inference connection' })
    expect(within(dialog).getByText('Acme Anthropic')).toBeInTheDocument()
    expect(within(dialog).getByText(
      'Disable this connection from serving model routes while preserving its name.',
    )).toBeInTheDocument()
    expect(within(dialog).queryByText('https://proxy.acme.test/v1/messages')).not.toBeInTheDocument()
    await user.click(within(dialog).getByRole('button', { name: 'Delete connection' }))

    expect(mockDeleteConnection).toHaveBeenCalledWith('connection-acme')
  })

  it('confirms the exact team model with the destructive dialog pattern', async () => {
    const user = userEvent.setup()
    mockModelsReturn = {
      ...mockModelsReturn,
      data: { models: [...catalogModels, teamModel] },
    }
    renderSection()

    await user.click(screen.getByRole('button', { name: 'Delete model Qwen Cruyff' }))
    const dialog = screen.getByRole('alertdialog', { name: 'Delete model' })

    expect(within(dialog).getByText('Qwen Cruyff')).toBeInTheDocument()
    expect(within(dialog).getByText(
      'Deactivate this model and its routes; agents and usage remain.',
    )).toBeInTheDocument()
    expect(within(dialog).queryByText('qwen-cruyff')).not.toBeInTheDocument()

    await user.click(within(dialog).getByRole('button', { name: 'Delete model' }))
    expect(mockDeleteModel).toHaveBeenCalledWith('model-qwen')
  })
})
