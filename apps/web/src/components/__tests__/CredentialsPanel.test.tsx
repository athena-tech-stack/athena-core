import { act, fireEvent, render, screen, waitFor, within } from '@testing-library/react'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import userEvent from '@testing-library/user-event'

import CredentialsPanel from '../CredentialsPanel'
import { WEB_MODAL_EXIT_DURATION_MS } from '../ui/useModalPresence'

const mockCreateMutateAsync = vi.fn()
const mockCreateProviderMutateAsync = vi.fn()
const mockDeleteMutateAsync = vi.fn()
const mockCredentialsRefetch = vi.fn()

type CredentialFixture = {
  id: string
  lab_id: string
  credential_type: string
  provider_type: string | null
  is_active: boolean
  name: string
  description: string | null
  config: Record<string, unknown> | null
  last_accessed_at: string | null
  created_by: string | null
  created_at: string
  updated_at: string
}

type CredentialsQueryFixture = {
  data: {
    credentials: CredentialFixture[]
    total: number
  } | undefined
  isLoading: boolean
  isError: boolean
  refetch: typeof mockCredentialsRefetch
}

let mockCredentialsReturn: CredentialsQueryFixture = {
  data: {
    credentials: [],
    total: 0,
  },
  isLoading: false,
  isError: false,
  refetch: mockCredentialsRefetch,
}

let mockCreateSecretReturn = {
  mutateAsync: mockCreateMutateAsync,
  isPending: false,
}

let mockCreateProviderCredentialReturn = {
  mutateAsync: mockCreateProviderMutateAsync,
  isPending: false,
}

let mockDeleteCredentialReturn = {
  mutateAsync: mockDeleteMutateAsync,
}

vi.mock('@/api/hooks', () => ({
  useCredentials: () => mockCredentialsReturn,
  useCreateSecret: () => mockCreateSecretReturn,
  useCreateProviderCredential: () => mockCreateProviderCredentialReturn,
  useDeleteCredential: () => mockDeleteCredentialReturn,
}))

function makeCredential(overrides: Partial<CredentialFixture>): CredentialFixture {
  return {
    id: 'credential-1',
    lab_id: 'lab-1',
    credential_type: 'secret',
    provider_type: null,
    is_active: true,
    name: 'OPENAI_API_KEY',
    description: null,
    config: null,
    last_accessed_at: null,
    created_by: 'user-1',
    created_at: '2026-03-19T10:00:00Z',
    updated_at: '2026-03-19T10:00:00Z',
    ...overrides,
  }
}

describe('CredentialsPanel', () => {
  beforeEach(() => {
    vi.clearAllMocks()
    mockCredentialsReturn = {
      data: { credentials: [], total: 0 },
      isLoading: false,
      isError: false,
      refetch: mockCredentialsRefetch,
    }
    mockCreateSecretReturn = {
      mutateAsync: mockCreateMutateAsync,
      isPending: false,
    }
    mockCreateProviderCredentialReturn = {
      mutateAsync: mockCreateProviderMutateAsync,
      isPending: false,
    }
    mockDeleteCredentialReturn = {
      mutateAsync: mockDeleteMutateAsync,
    }
  })

  afterEach(() => {
    vi.useRealTimers()
  })

  it('renders separate empty states and add actions for secrets and providers', () => {
    render(<CredentialsPanel labId="lab-1" />)

    expect(screen.getByText('No secrets configured.')).toBeInTheDocument()
    expect(screen.getByText('No providers configured.')).toBeInTheDocument()
    expect(screen.getByRole('button', { name: 'Add Secret' })).toBeInTheDocument()
    expect(screen.getByRole('button', { name: 'Add Provider' })).toBeInTheDocument()
    expect(screen.queryByRole('button', { name: 'Add Credential' })).not.toBeInTheDocument()
  })

  it('uses one centered loader during the first load', () => {
    mockCredentialsReturn = {
      data: undefined,
      isLoading: true,
      isError: false,
      refetch: mockCredentialsRefetch,
    }

    render(<CredentialsPanel labId="lab-1" />)

    expect(screen.getByRole('status', { name: 'Loading' })).toBeInTheDocument()
    expect(screen.queryByText('Loading credentials…')).not.toBeInTheDocument()
    expect(screen.queryByRole('heading', { name: 'Secrets' })).not.toBeInTheDocument()
    expect(screen.queryByRole('heading', { name: 'Providers' })).not.toBeInTheDocument()
    expect(screen.queryByText('No secrets configured.')).not.toBeInTheDocument()
    expect(screen.queryByText('No providers configured.')).not.toBeInTheDocument()
  })

  it('shows one retryable collection error when the first load fails', () => {
    mockCredentialsReturn = {
      data: undefined,
      isLoading: false,
      isError: true,
      refetch: mockCredentialsRefetch,
    }

    render(<CredentialsPanel labId="lab-1" />)

    expect(screen.getAllByRole('alert')).toHaveLength(1)
    expect(screen.getByText('Unable to load credentials.')).toBeInTheDocument()
    expect(screen.queryByText('No secrets configured.')).not.toBeInTheDocument()

    fireEvent.click(screen.getByRole('button', { name: 'Retry' }))
    expect(mockCredentialsRefetch).toHaveBeenCalledTimes(1)
  })

  it('keeps the credential snapshot visible when a background refresh fails', () => {
    mockCredentialsReturn = {
      data: {
        credentials: [makeCredential({ name: 'OPENAI_API_KEY' })],
        total: 1,
      },
      isLoading: false,
      isError: true,
      refetch: mockCredentialsRefetch,
    }

    render(<CredentialsPanel labId="lab-1" />)

    expect(screen.getByText('OPENAI_API_KEY')).toBeInTheDocument()
    expect(screen.queryByText('Unable to load credentials.')).not.toBeInTheDocument()
  })

  it('opens a secret-only dialog from the secrets section', async () => {
    const user = userEvent.setup()

    render(<CredentialsPanel labId="lab-1" />)

    await user.click(screen.getByRole('button', { name: 'Add Secret' }))

    const dialog = screen.getByRole('dialog', { name: 'Add secret' })
    expect(within(dialog).getByLabelText(/^name$/i)).toBeInTheDocument()
    expect(within(dialog).getByLabelText(/^value$/i)).toHaveValue('')
    expect(within(dialog).getByLabelText(/description/i)).toBeInTheDocument()
    expect(within(dialog).queryByLabelText(/^type$/i)).not.toBeInTheDocument()
    expect(within(dialog).queryByLabelText(/^provider$/i)).not.toBeInTheDocument()
  })

  it('preserves the secret value while trimming metadata, closes the dialog, and resets fields after success', async () => {
    const user = userEvent.setup()

    mockCreateMutateAsync.mockResolvedValueOnce({ id: 'secret-1' })

    render(<CredentialsPanel labId="lab-1" />)

    await user.click(screen.getByRole('button', { name: 'Add Secret' }))
    let dialog = screen.getByRole('dialog', { name: 'Add secret' })
    await user.type(within(dialog).getByLabelText(/^name$/i), '  TEST_SECRET  ')
    await user.type(within(dialog).getByLabelText(/^value$/i), '  super-secret-value  ')
    await user.type(within(dialog).getByLabelText(/description/i), '  Provider token  ')
    await user.click(within(dialog).getByRole('button', { name: 'Add Secret' }))

    await waitFor(() => {
      expect(mockCreateMutateAsync).toHaveBeenCalledWith({
        labId: 'lab-1',
        data: {
          name: 'TEST_SECRET',
          value: '  super-secret-value  ',
          description: 'Provider token',
        },
      })
    })

    await waitFor(() => {
      expect(screen.queryByRole('dialog', { name: 'Add secret' })).not.toBeInTheDocument()
    })

    await user.click(screen.getByRole('button', { name: 'Add Secret' }))
    dialog = screen.getByRole('dialog', { name: 'Add secret' })

    expect(within(dialog).getByLabelText(/^name$/i)).toHaveValue('')
    expect(within(dialog).getByLabelText(/^value$/i)).toHaveValue('')
    expect(within(dialog).getByLabelText(/description/i)).toHaveValue('')
  })

  it.each([' \t ', '\nfirst line\nsecond line\n'])('preserves whitespace in secret %j', async (value) => {
    render(<CredentialsPanel labId="lab-1" />)
    fireEvent.click(screen.getByRole('button', { name: 'Add Secret' }))
    const dialog = screen.getByRole('dialog', { name: 'Add secret' })
    fireEvent.change(within(dialog).getByLabelText(/^name$/i), { target: { value: 'TEST_SECRET' } })
    fireEvent.change(within(dialog).getByLabelText(/^value$/i), { target: { value } })
    fireEvent.click(within(dialog).getByRole('button', { name: 'Add Secret' }))

    await waitFor(() => expect(mockCreateMutateAsync).toHaveBeenCalledWith({
      labId: 'lab-1',
      data: { name: 'TEST_SECRET', value, description: undefined },
    }))
  })

  it('renders secrets and providers in their own sections', () => {
    mockCredentialsReturn = {
      data: {
        credentials: [
          makeCredential({
            id: 'secret-1',
            credential_type: 'secret',
            provider_type: null,
            name: 'OPENAI_API_KEY',
            description: 'Shared provider key',
            last_accessed_at: '2026-03-20T10:00:00Z',
          }),
          makeCredential({
            id: 'provider-1',
            credential_type: 'provider',
            provider_type: 'gcs',
            name: 'gcs-prod',
            description: 'External artifact reader',
          }),
        ],
        total: 2,
      },
      isLoading: false,
      isError: false,
      refetch: mockCredentialsRefetch,
    }

    render(<CredentialsPanel labId="lab-1" />)

    const secrets = screen.getByRole('region', { name: 'Secrets' })
    const providers = screen.getByRole('region', { name: 'Providers' })

    expect(within(secrets).getByText('OPENAI_API_KEY')).toHaveClass('font-mono')
    expect(within(secrets).queryByText('secret')).not.toBeInTheDocument()
    expect(
      within(secrets).getByText((_content, element) =>
        element?.tagName.toLowerCase() === 'p'
        && element.textContent?.includes('Shared provider key')
        && element.textContent.includes('Last used'),
      ),
    ).toBeInTheDocument()
    expect(within(secrets).getByRole('button', { name: 'Delete secret' })).toBeInTheDocument()
    expect(within(secrets).queryByText('gcs-prod')).not.toBeInTheDocument()

    expect(within(providers).getByText('gcs-prod')).toHaveClass('font-mono')
    expect(within(providers).getByText('GCS')).toHaveClass('rounded-full', 'font-mono')
    expect(within(providers).getByText('External artifact reader')).toBeInTheDocument()
    expect(within(providers).getByRole('button', { name: 'Delete connection' })).toBeInTheDocument()
    expect(within(providers).queryByText('OPENAI_API_KEY')).not.toBeInTheDocument()
  })

  it('submits GCS providers through the provider mutation', async () => {
    const user = userEvent.setup()

    mockCreateProviderMutateAsync.mockResolvedValueOnce({ id: 'credential-1' })

    render(<CredentialsPanel labId="lab-1" />)

    await user.click(screen.getByRole('button', { name: 'Add Provider' }))
    const dialog = screen.getByRole('dialog', { name: 'Add provider' })
    expect(within(dialog).getByLabelText(/^provider$/i)).toHaveTextContent('GCS')
    await user.click(within(dialog).getByLabelText(/^provider$/i))
    expect(screen.getByRole('option', { name: 'GCS' })).toBeInTheDocument()
    expect(screen.getByRole('option', { name: 'S3-compatible' })).toBeInTheDocument()
    expect(screen.getByRole('option', { name: 'Shared filesystem' })).toBeInTheDocument()
    await user.click(screen.getByRole('option', { name: 'GCS' }))
    expect(within(dialog).queryByLabelText(/^type$/i)).not.toBeInTheDocument()

    await user.type(within(dialog).getByLabelText(/^name$/i), '  gcs-prod  ')
    await user.click(within(dialog).getByLabelText(/credential payload/i))
    await user.paste('  {"type":"service_account","project_id":"demo"}  ')
    await user.type(within(dialog).getByLabelText(/description/i), '  External artifact reader  ')
    await user.click(within(dialog).getByRole('button', { name: 'Add Provider' }))

    await waitFor(() => {
      expect(mockCreateProviderMutateAsync).toHaveBeenCalledWith({
        labId: 'lab-1',
        data: {
          name: 'gcs-prod',
          provider_type: 'gcs',
          value: '{"type":"service_account","project_id":"demo"}',
          config: {},
          description: 'External artifact reader',
        },
      })
    })

    await waitFor(() => {
      expect(screen.queryByRole('dialog', { name: 'Add provider' })).not.toBeInTheDocument()
    })
  })

  it('submits shared filesystem provider config without a credential payload', async () => {
    const user = userEvent.setup()

    mockCreateProviderMutateAsync.mockResolvedValueOnce({ id: 'credential-1' })

    render(<CredentialsPanel labId="lab-1" />)

    await user.click(screen.getByRole('button', { name: 'Add Provider' }))
    const dialog = screen.getByRole('dialog', { name: 'Add provider' })
    await user.click(within(dialog).getByLabelText(/^provider$/i))
    await user.click(screen.getByRole('option', { name: 'Shared filesystem' }))

    expect(within(dialog).queryByLabelText(/credential payload/i)).not.toBeInTheDocument()
    await user.type(within(dialog).getByLabelText(/^name$/i), '  nfs-prod  ')
    await user.type(within(dialog).getByLabelText(/allowed prefixes/i), '/mnt/data\n/workspace/shared')
    await user.click(within(dialog).getByRole('button', { name: 'Add Provider' }))

    await waitFor(() => {
      expect(mockCreateProviderMutateAsync).toHaveBeenCalledWith({
        labId: 'lab-1',
        data: {
          name: 'nfs-prod',
          provider_type: 'shared_fs',
          value: null,
          config: { allowed_prefixes: ['/mnt/data', '/workspace/shared'] },
          description: undefined,
        },
      })
    })
  })

  it('keeps draft provider stable during close animation and resets after exit', () => {
    vi.useFakeTimers()

    render(<CredentialsPanel labId="lab-1" />)

    fireEvent.click(screen.getByRole('button', { name: 'Add Provider' }))
    let dialog = screen.getByRole('dialog', { name: 'Add provider' })

    fireEvent.click(within(dialog).getByLabelText(/^provider$/i))
    fireEvent.click(screen.getByRole('option', { name: 'Shared filesystem' }))
    expect(within(dialog).getByLabelText(/^provider$/i)).toHaveTextContent('Shared filesystem')

    fireEvent.click(within(dialog).getByRole('button', { name: 'Cancel' }))

    dialog = screen.getByRole('dialog', { name: 'Add provider' })
    expect(dialog).toHaveAttribute('data-state', 'closed')
    expect(within(dialog).getByLabelText(/^provider$/i)).toHaveTextContent('Shared filesystem')

    act(() => {
      vi.advanceTimersByTime(WEB_MODAL_EXIT_DURATION_MS)
    })

    expect(screen.queryByRole('dialog', { name: 'Add provider' })).not.toBeInTheDocument()

    fireEvent.click(screen.getByRole('button', { name: 'Add Provider' }))
    expect(
      within(screen.getByRole('dialog', { name: 'Add provider' })).getByLabelText(/^provider$/i),
    ).toHaveTextContent('GCS')
  })

  it('shows validation errors for missing secret fields', async () => {
    const user = userEvent.setup()

    render(<CredentialsPanel labId="lab-1" />)

    await user.click(screen.getByRole('button', { name: 'Add Secret' }))
    const dialog = screen.getByRole('dialog', { name: 'Add secret' })
    await user.click(within(dialog).getByRole('button', { name: 'Add Secret' }))

    expect(within(dialog).getByText('Name is required')).toBeInTheDocument()

    await user.type(within(dialog).getByLabelText(/^name$/i), 'TEST_SECRET')
    await user.click(within(dialog).getByRole('button', { name: 'Add Secret' }))

    expect(within(dialog).getByText('Value is required')).toBeInTheDocument()
  })

  it('shows validation errors for missing provider payloads', async () => {
    const user = userEvent.setup()

    render(<CredentialsPanel labId="lab-1" />)

    await user.click(screen.getByRole('button', { name: 'Add Provider' }))
    const dialog = screen.getByRole('dialog', { name: 'Add provider' })
    await user.type(within(dialog).getByLabelText(/^name$/i), 'gcs-prod')
    await user.click(within(dialog).getByRole('button', { name: 'Add Provider' }))

    expect(within(dialog).getByText('Credential payload is required')).toBeInTheDocument()
  })

  it('shows mutation errors in the secret dialog and keeps it open', async () => {
    const user = userEvent.setup()

    mockCreateMutateAsync.mockRejectedValueOnce(new Error('Secret create failed'))

    render(<CredentialsPanel labId="lab-1" />)

    await user.click(screen.getByRole('button', { name: 'Add Secret' }))
    const dialog = screen.getByRole('dialog', { name: 'Add secret' })
    await user.type(within(dialog).getByLabelText(/^name$/i), 'TEST_SECRET')
    await user.type(within(dialog).getByLabelText(/^value$/i), 'secret-value')
    await user.click(within(dialog).getByRole('button', { name: 'Add Secret' }))

    expect(await within(dialog).findByText('Secret create failed')).toBeInTheDocument()
    expect(within(dialog).getByLabelText(/^name$/i)).toBeInTheDocument()
  })

  it('deletes an existing secret only after confirming the danger dialog', async () => {
    const user = userEvent.setup()

    mockDeleteMutateAsync.mockResolvedValueOnce(undefined)
    mockCredentialsReturn = {
      data: {
        credentials: [
          makeCredential({
            id: 'credential-1',
            credential_type: 'secret',
            provider_type: null,
            name: 'DELETE_ME',
          }),
        ],
        total: 1,
      },
      isLoading: false,
      isError: false,
      refetch: mockCredentialsRefetch,
    }

    render(<CredentialsPanel labId="lab-1" />)

    await user.click(screen.getByRole('button', { name: 'Delete secret' }))

    expect(mockDeleteMutateAsync).not.toHaveBeenCalled()

    const dialog = screen.getByRole('alertdialog', { name: 'Delete secret' })
    expect(within(dialog).getByText('DELETE_ME')).toBeInTheDocument()
    expect(within(dialog).getByText(
      'Permanently delete this secret? Runs using it may fail.',
    )).toBeInTheDocument()

    await user.click(within(dialog).getByRole('button', { name: 'Delete secret' }))

    await waitFor(() => {
      expect(mockDeleteMutateAsync).toHaveBeenCalledWith({
        labId: 'lab-1',
        credentialId: 'credential-1',
      })
    })
  })

  it('keeps the credential and description after deletion fails and allows another attempt', async () => {
    const user = userEvent.setup()
    mockDeleteMutateAsync
      .mockRejectedValueOnce(new Error('Request failed'))
      .mockResolvedValueOnce(undefined)
    mockCredentialsReturn.data = {
      credentials: [makeCredential({ description: 'Used to publish release artifacts.' })],
      total: 1,
    }

    render(<CredentialsPanel labId="lab-1" />)
    await user.click(screen.getByRole('button', { name: 'Delete secret' }))
    await user.click(within(screen.getByRole('alertdialog')).getByRole('button', { name: 'Delete secret' }))

    expect(await screen.findByRole('alert')).toHaveTextContent('Could not delete credential.')
    await waitFor(() => expect(screen.queryByRole('alertdialog')).not.toBeInTheDocument())
    expect(screen.getByText('OPENAI_API_KEY')).toBeInTheDocument()
    expect(screen.getByText('Used to publish release artifacts.')).toBeInTheDocument()
    expect(screen.queryByRole('button', { name: 'Retry' })).not.toBeInTheDocument()

    await user.click(screen.getByRole('button', { name: 'Delete secret' }))
    await user.click(within(screen.getByRole('alertdialog')).getByRole('button', { name: 'Delete secret' }))

    await waitFor(() => expect(screen.queryByRole('alertdialog')).not.toBeInTheDocument())
    expect(screen.queryByRole('alert')).not.toBeInTheDocument()
    expect(mockDeleteMutateAsync).toHaveBeenCalledTimes(2)
    expect(mockDeleteMutateAsync).toHaveBeenLastCalledWith({ labId: 'lab-1', credentialId: 'credential-1' })
  })

  it('does not delete a provider connection when the confirm dialog is cancelled', async () => {
    const user = userEvent.setup()

    mockCredentialsReturn = {
      data: {
        credentials: [
          makeCredential({
            id: 'credential-1',
            credential_type: 'provider',
            provider_type: 'gcs',
            name: 'gcs-prod',
          }),
        ],
        total: 1,
      },
      isLoading: false,
      isError: false,
      refetch: mockCredentialsRefetch,
    }

    render(<CredentialsPanel labId="lab-1" />)

    await user.click(screen.getByRole('button', { name: 'Delete connection' }))

    const dialog = screen.getByRole('alertdialog', { name: 'Delete connection' })
    expect(within(dialog).getByText('gcs-prod')).toBeInTheDocument()
    expect(within(dialog).getByText(
      'Permanently delete this connection? Runs using it may fail.',
    )).toBeInTheDocument()
    await user.click(within(dialog).getByRole('button', { name: 'Cancel' }))

    expect(mockDeleteMutateAsync).not.toHaveBeenCalled()
  })
})
