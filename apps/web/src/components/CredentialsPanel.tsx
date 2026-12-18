import LoadingSpinner from '@athena/frontend/LoadingSpinner'
import { useId, useState } from 'react'
import {
  AlertCircle,
  Database,
  Key,
  Trash2,
  type LucideIcon,
} from 'lucide-react'
import {
  useCreateProviderCredential,
  useCreateSecret,
  useCredentials,
  useDeleteCredential,
} from '@/api/hooks'
import type { Credential } from '@/types'
import CenteredLoader from './ui/CenteredLoader'
import StandardDialog from './ui/StandardDialog'
import CollectionState from './ui/CollectionState'
import DialogSelect from './ui/DialogSelect'
import { PanelItemChip, PanelItemRow } from './ui/PanelItemRow'
import { PanelSection, PanelSectionHeader } from './ui/PanelSection'

interface CredentialsPanelProps {
  labId: string
}

type AddDialogType = 'secret' | 'provider'
type ProviderType = 'gcs' | 's3' | 'shared_fs'

const PROVIDER_LABELS: Record<ProviderType, string> = {
  gcs: 'GCS',
  s3: 'S3-compatible',
  shared_fs: 'Shared filesystem',
}

const PROVIDER_OPTIONS = Object.entries(PROVIDER_LABELS).map(([value, label]) => ({
  value,
  label,
}))

function providerLabel(providerType: string | null) {
  if (!providerType) return 'provider'
  if (providerType in PROVIDER_LABELS) {
    return PROVIDER_LABELS[providerType as ProviderType]
  }
  return providerType
}

function DeleteCredentialDialog({
  credential,
  isDeleting,
  open,
  onClose,
  onConfirm,
}: {
  credential: Credential
  isDeleting: boolean
  open: boolean
  onClose: () => void
  onConfirm: () => void
}) {
  const isProvider = credential.credential_type === 'provider'
  const deleteLabel = isProvider ? 'Delete connection' : 'Delete secret'
  const resourceLabel = isProvider ? 'connection' : 'secret'

  return (
    <StandardDialog
      open={open}
      role="alertdialog"
      tone="danger"
      size="lg"
      icon={<Trash2 className="h-4 w-4" />}
      title={deleteLabel}
      description={`Permanently delete this ${resourceLabel}? Runs using it may fail.`}
      onClose={() => {
        if (!isDeleting) onClose()
      }}
      footer={
        <>
          <button
            type="button"
            className="btn-secondary btn-sm"
            onClick={onClose}
            disabled={isDeleting}
          >
            Cancel
          </button>
          <button
            type="button"
            className="btn-danger btn-sm"
            onClick={onConfirm}
            disabled={isDeleting}
          >
            {isDeleting ? 'Deleting...' : deleteLabel}
          </button>
        </>
      }
    >
      <p className="truncate text-sm font-medium text-fg" title={credential.name}>
        {credential.name}
      </p>
    </StandardDialog>
  )
}

function CredentialItem({
  credential,
  onDelete,
  isDeleting,
}: {
  credential: Credential
  onDelete: () => Promise<void>
  isDeleting: boolean
}) {
  const [deleteOpen, setDeleteOpen] = useState(false)
  const [deleteFailed, setDeleteFailed] = useState(false)
  const isProvider = credential.credential_type === 'provider'
  const deleteLabel = isProvider ? 'Delete connection' : 'Delete secret'
  const lastUsedLabel = credential.last_accessed_at
    ? `Last used ${new Date(credential.last_accessed_at).toLocaleDateString()}`
    : null
  const hasMetadata = Boolean(credential.description || lastUsedLabel)

  return (
    <PanelItemRow
      icon={isProvider ? (
        <Database className="h-4 w-4 text-fg-muted" />
      ) : (
        <Key className="h-4 w-4 text-fg-muted" />
      )}
      title={credential.name}
      chips={(
        <>
          {isProvider ? (
            <PanelItemChip>{providerLabel(credential.provider_type)}</PanelItemChip>
          ) : null}
          {!credential.is_active ? (
            <PanelItemChip tone="danger">Inactive</PanelItemChip>
          ) : null}
          {deleteFailed ? (
            <span role="alert" className="min-w-0 truncate text-xs text-error" title="Could not delete credential.">
              Could not delete credential.
            </span>
          ) : null}
        </>
      )}
      metadata={hasMetadata ? (
        <>
          {credential.description ? <span>{credential.description}</span> : null}
          {credential.description && lastUsedLabel ? ' · ' : null}
          {lastUsedLabel ? <span>{lastUsedLabel}</span> : null}
        </>
      ) : null}
      actions={(
        <button
          onClick={() => setDeleteOpen(true)}
          disabled={isDeleting}
          className="btn-ghost btn-icon btn-sm text-error hover:bg-error/10"
          title={deleteLabel}
          aria-label={deleteLabel}
          aria-busy={isDeleting}
        >
          {isDeleting ? (
            <LoadingSpinner label="Deleting credential" decorative />
          ) : (
            <Trash2 className="w-4 h-4" />
          )}
        </button>
      )}
    >

      <DeleteCredentialDialog
        credential={credential}
        isDeleting={isDeleting}
        open={deleteOpen}
        onClose={() => setDeleteOpen(false)}
        onConfirm={() => {
          setDeleteFailed(false)
          void onDelete().then(
            () => setDeleteOpen(false),
            () => {
              setDeleteFailed(true)
              setDeleteOpen(false)
            },
          )
        }}
      />
    </PanelItemRow>
  )
}

function CredentialSection({
  title,
  description,
  icon,
  action,
  credentials,
  emptyTitle,
  emptyDescription,
  emptyIcon,
  onDelete,
  deletingId,
  bordered = true,
}: {
  title: string
  description: string
  icon: React.ReactNode
  action: React.ReactNode
  credentials: Credential[]
  emptyTitle: string
  emptyDescription: string
  emptyIcon: LucideIcon
  onDelete: (credentialId: string) => Promise<void>
  deletingId: string | null
  bordered?: boolean
}) {
  const titleId = useId()

  return (
    <PanelSection aria-labelledby={titleId} bordered={bordered} innerClassName="space-y-4">
      <PanelSectionHeader
        titleId={titleId}
        title={title}
        description={description}
        icon={icon}
        action={action}
      />

      {credentials.length === 0 ? (
        <CollectionState
          kind="empty"
          icon={emptyIcon}
          title={emptyTitle}
          description={emptyDescription}
        />
      ) : (
        <div className="space-y-2">
          {credentials.map((credential) => (
            <CredentialItem
              key={credential.id}
              credential={credential}
              onDelete={() => onDelete(credential.id)}
              isDeleting={deletingId === credential.id}
            />
          ))}
        </div>
      )}
    </PanelSection>
  )
}

export default function CredentialsPanel({ labId }: CredentialsPanelProps) {
  const secretFormId = useId()
  const providerFormId = useId()
  const [addDialogType, setAddDialogType] = useState<AddDialogType | null>(null)
  const [providerType, setProviderType] = useState<ProviderType>('gcs')
  const [name, setName] = useState('')
  const [value, setValue] = useState('')
  const [description, setDescription] = useState('')
  const [s3Region, setS3Region] = useState('')
  const [s3EndpointUrl, setS3EndpointUrl] = useState('')
  const [s3PathStyle, setS3PathStyle] = useState(false)
  const [sharedFsPrefixes, setSharedFsPrefixes] = useState('')
  const [error, setError] = useState<string | null>(null)
  const [deletingId, setDeletingId] = useState<string | null>(null)

  const credentialsQuery = useCredentials(labId)
  const { data, isLoading, isError } = credentialsQuery
  const createSecret = useCreateSecret()
  const createProviderCredential = useCreateProviderCredential()
  const deleteCredential = useDeleteCredential()

  const credentials = data?.credentials ?? []
  const secrets = credentials.filter((credential) => credential.credential_type === 'secret')
  const providerConnections = credentials.filter(
    (credential) => credential.credential_type === 'provider',
  )
  const isSubmitting = createSecret.isPending || createProviderCredential.isPending

  const resetForm = () => {
    setProviderType('gcs')
    setName('')
    setValue('')
    setDescription('')
    setS3Region('')
    setS3EndpointUrl('')
    setS3PathStyle(false)
    setSharedFsPrefixes('')
    setError(null)
  }

  const openAddDialog = (type: AddDialogType) => {
    resetForm()
    setAddDialogType(type)
  }

  const handleCancel = () => {
    if (isSubmitting) return
    setAddDialogType(null)
  }

  const handleSecretSubmit = async (e: React.FormEvent) => {
    e.preventDefault()

    const trimmedName = name.trim()
    const trimmedDescription = description.trim()

    if (!trimmedName) {
      setError('Name is required')
      return
    }
    if (!value) {
      setError('Value is required')
      return
    }

    setError(null)

    try {
      await createSecret.mutateAsync({
        labId,
        data: {
          name: trimmedName,
          value,
          description: trimmedDescription || undefined,
        },
      })
      setAddDialogType(null)
    } catch (err) {
      if (err instanceof Error) {
        setError(err.message)
      } else {
        setError('Failed to create secret')
      }
    }
  }

  const handleProviderSubmit = async (e: React.FormEvent) => {
    e.preventDefault()

    const trimmedName = name.trim()
    const trimmedValue = value.trim()
    const trimmedDescription = description.trim()

    if (!trimmedName) {
      setError('Name is required')
      return
    }
    if (providerType === 'shared_fs') {
      const prefixes = sharedFsPrefixes
        .split('\n')
        .map((prefix) => prefix.trim())
        .filter(Boolean)
      if (prefixes.length === 0) {
        setError('At least one allowed prefix is required')
        return
      }
    } else if (!trimmedValue) {
      setError('Credential payload is required')
      return
    }

    setError(null)

    try {
      const config: Record<string, unknown> = {}
      if (providerType === 's3') {
        if (s3Region.trim()) config.region = s3Region.trim()
        if (s3EndpointUrl.trim()) config.endpoint_url = s3EndpointUrl.trim()
        if (s3PathStyle) config.path_style = true
      } else if (providerType === 'shared_fs') {
        config.allowed_prefixes = sharedFsPrefixes
          .split('\n')
          .map((prefix) => prefix.trim())
          .filter(Boolean)
      }

      await createProviderCredential.mutateAsync({
        labId,
        data: {
          name: trimmedName,
          provider_type: providerType,
          value: providerType === 'shared_fs' ? null : trimmedValue,
          config,
          description: trimmedDescription || undefined,
        },
      })
      setAddDialogType(null)
    } catch (err) {
      if (err instanceof Error) {
        setError(err.message)
      } else {
        setError('Failed to create provider connection')
      }
    }
  }

  const handleDelete = async (credentialId: string) => {
    setDeletingId(credentialId)
    try {
      await deleteCredential.mutateAsync({ labId, credentialId })
    } finally {
      setDeletingId(null)
    }
  }

  if (isLoading && data === undefined) {
    return (
      <PanelSection bordered={false}>
        <CenteredLoader className="min-h-48" />
      </PanelSection>
    )
  }

  if (isError && data === undefined) {
    return (
      <PanelSection bordered={false}>
        <CollectionState
          kind="error"
          title="Unable to load credentials."
          onRetry={() => credentialsQuery.refetch()}
        />
      </PanelSection>
    )
  }

  return (
    <div>
      <CredentialSection
        title="Secrets"
        description="Store lab-scoped secrets for runs and blocks to resolve by name."
        icon={<Key className="h-5 w-5" />}
        action={(
          <button
            type="button"
            onClick={() => openAddDialog('secret')}
            className="btn-primary btn-sm flex items-center gap-1.5"
          >
            <Key className="h-3.5 w-3.5" />
            Add Secret
          </button>
        )}
        credentials={secrets}
        emptyTitle="No secrets configured."
        emptyDescription="Add encrypted values for blocks and runs to resolve by name."
        emptyIcon={Key}
        onDelete={handleDelete}
        deletingId={deletingId}
      />

      <CredentialSection
        title="Providers"
        description="Store reusable provider connections for external artifacts and storage."
        icon={<Database className="h-5 w-5" />}
        action={(
          <button
            type="button"
            onClick={() => openAddDialog('provider')}
            className="btn-primary btn-sm flex items-center gap-1.5"
          >
            <Database className="h-3.5 w-3.5" />
            Add Provider
          </button>
        )}
        credentials={providerConnections}
        emptyTitle="No providers configured."
        emptyDescription="Add GCS, S3-compatible, or shared filesystem providers."
        emptyIcon={Database}
        onDelete={handleDelete}
        deletingId={deletingId}
      />

      <StandardDialog
        open={addDialogType === 'secret'}
        title="Add secret"
        description="Store an encrypted lab-scoped value that runs can resolve by name."
        icon={<Key className="h-4 w-4" />}
        size="lg"
        onClose={handleCancel}
        onExited={resetForm}
        footer={(
          <>
            <button
              type="button"
              onClick={handleCancel}
              className="btn-secondary btn-sm"
              disabled={isSubmitting}
            >
              Cancel
            </button>
            <button
              type="submit"
              form={secretFormId}
              disabled={isSubmitting}
              className="btn-primary btn-sm disabled:opacity-50"
            >
              {isSubmitting ? 'Adding...' : 'Add Secret'}
            </button>
          </>
        )}
      >
        <form
          id={secretFormId}
          onSubmit={handleSecretSubmit}
          className="space-y-3"
        >
          <div>
            <label htmlFor="secret-name" className="mb-1 block text-sm text-fg-muted">
              Name
            </label>
            <input
              id="secret-name"
              type="text"
              value={name}
              onChange={(e) => setName(e.target.value)}
              placeholder="HUGGINGFACE_TOKEN"
              className="w-full rounded border border-line bg-bg px-3 py-2 font-mono text-sm text-fg placeholder:text-fg-subtle outline-none transition-colors focus:border-athena-400"
              autoFocus={true}
              autoCapitalize="off"
              autoCorrect="off"
              spellCheck={false}
              disabled={isSubmitting}
            />
          </div>

          <div>
            <label htmlFor="secret-value" className="mb-1 block text-sm text-fg-muted">
              Value
            </label>
            <textarea
              id="secret-value"
              value={value}
              onChange={(e) => setValue(e.target.value)}
              placeholder="Paste secret value"
              className="min-h-[136px] w-full resize-y rounded border border-line bg-bg px-3 py-2 font-mono text-sm text-fg placeholder:text-fg-subtle outline-none transition-colors focus:border-athena-400"
              autoComplete="new-password"
              spellCheck={false}
              disabled={isSubmitting}
            />
          </div>

          <div>
            <label htmlFor="secret-description" className="mb-1 block text-sm text-fg-muted">
              Description (optional)
            </label>
            <input
              id="secret-description"
              type="text"
              value={description}
              onChange={(e) => setDescription(e.target.value)}
              placeholder="Provider, environment, or teammate note"
              className="w-full rounded border border-line bg-bg px-3 py-2 text-sm text-fg placeholder:text-fg-subtle outline-none transition-colors focus:border-athena-400"
              disabled={isSubmitting}
            />
          </div>

          <p className="text-xs text-fg-muted">
            Encrypted at rest. Athena will not show the raw value again after you save it.
          </p>

          {error ? (
            <div className="flex items-start gap-2 rounded-lg border border-error/30 bg-error/10 px-3 py-2 text-xs text-error">
              <AlertCircle className="mt-0.5 h-4 w-4 shrink-0" />
              <span>{error}</span>
            </div>
          ) : null}
        </form>
      </StandardDialog>

      <StandardDialog
        open={addDialogType === 'provider'}
        title="Add provider"
        description="Store a reusable provider connection for external artifacts and storage."
        icon={<Database className="h-4 w-4" />}
        size="lg"
        onClose={handleCancel}
        onExited={resetForm}
        footer={(
          <>
            <button
              type="button"
              onClick={handleCancel}
              className="btn-secondary btn-sm"
              disabled={isSubmitting}
            >
              Cancel
            </button>
            <button
              type="submit"
              form={providerFormId}
              disabled={isSubmitting}
              className="btn-primary btn-sm disabled:opacity-50"
            >
              {isSubmitting ? 'Adding...' : 'Add Provider'}
            </button>
          </>
        )}
      >
        <form
          id={providerFormId}
          onSubmit={handleProviderSubmit}
          className="space-y-3"
        >
          <div>
            <label htmlFor="provider-name" className="mb-1 block text-sm text-fg-muted">
              Name
            </label>
            <input
              id="provider-name"
              type="text"
              value={name}
              onChange={(e) => setName(e.target.value)}
              placeholder="models-prod"
              className="w-full rounded border border-line bg-bg px-3 py-2 font-mono text-sm text-fg placeholder:text-fg-subtle outline-none transition-colors focus:border-athena-400"
              autoFocus={true}
              autoCapitalize="off"
              autoCorrect="off"
              spellCheck={false}
              disabled={isSubmitting}
            />
          </div>

          <div>
            <label htmlFor="provider-type" className="mb-1 block text-sm text-fg-muted">
              Provider
            </label>
            <DialogSelect
              id="provider-type"
              value={providerType}
              options={PROVIDER_OPTIONS}
              onChange={(nextValue) => setProviderType(nextValue as ProviderType)}
              disabled={isSubmitting}
            />
          </div>

          {providerType === 's3' ? (
            <div className="grid gap-3 sm:grid-cols-2">
              <div>
                <label htmlFor="s3-region" className="mb-1 block text-sm text-fg-muted">
                  Region
                </label>
                <input
                  id="s3-region"
                  type="text"
                  value={s3Region}
                  onChange={(e) => setS3Region(e.target.value)}
                  placeholder="us-east-1"
                  className="w-full rounded border border-line bg-bg px-3 py-2 text-sm text-fg placeholder:text-fg-subtle outline-none transition-colors focus:border-athena-400"
                  disabled={isSubmitting}
                />
              </div>
              <div>
                <label htmlFor="s3-endpoint" className="mb-1 block text-sm text-fg-muted">
                  Endpoint URL
                </label>
                <input
                  id="s3-endpoint"
                  type="url"
                  value={s3EndpointUrl}
                  onChange={(e) => setS3EndpointUrl(e.target.value)}
                  placeholder="https://s3.amazonaws.com"
                  className="w-full rounded border border-line bg-bg px-3 py-2 text-sm text-fg placeholder:text-fg-subtle outline-none transition-colors focus:border-athena-400"
                  disabled={isSubmitting}
                />
              </div>
              <label className="flex items-center gap-2 text-sm text-fg-muted sm:col-span-2">
                <input
                  type="checkbox"
                  checked={s3PathStyle}
                  onChange={(e) => setS3PathStyle(e.target.checked)}
                  className="dialog-checkbox"
                  disabled={isSubmitting}
                />
                Path-style addressing
              </label>
            </div>
          ) : null}

          {providerType === 'shared_fs' ? (
            <div>
              <label htmlFor="shared-fs-prefixes" className="mb-1 block text-sm text-fg-muted">
                Allowed Prefixes
              </label>
              <textarea
                id="shared-fs-prefixes"
                value={sharedFsPrefixes}
                onChange={(e) => setSharedFsPrefixes(e.target.value)}
                placeholder={"/mnt/data\n/workspace/shared"}
                className="min-h-[88px] w-full resize-y rounded border border-line bg-bg px-3 py-2 font-mono text-sm text-fg placeholder:text-fg-subtle outline-none transition-colors focus:border-athena-400"
                spellCheck={false}
                disabled={isSubmitting}
              />
            </div>
          ) : null}

          {providerType !== 'shared_fs' ? (
            <div>
              <label htmlFor="provider-value" className="mb-1 block text-sm text-fg-muted">
                Credential Payload
              </label>
              <textarea
                id="provider-value"
                value={value}
                onChange={(e) => setValue(e.target.value)}
                placeholder={
                  providerType === 's3'
                    ? '{"access_key_id":"...","secret_access_key":"..."}'
                    : '{"type":"service_account",...}'
                }
                className="min-h-[136px] w-full resize-y rounded border border-line bg-bg px-3 py-2 font-mono text-sm text-fg placeholder:text-fg-subtle outline-none transition-colors focus:border-athena-400"
                autoComplete="new-password"
                spellCheck={false}
                disabled={isSubmitting}
              />
            </div>
          ) : null}

          <div>
            <label htmlFor="provider-description" className="mb-1 block text-sm text-fg-muted">
              Description (optional)
            </label>
            <input
              id="provider-description"
              type="text"
              value={description}
              onChange={(e) => setDescription(e.target.value)}
              placeholder="Provider, environment, or teammate note"
              className="w-full rounded border border-line bg-bg px-3 py-2 text-sm text-fg placeholder:text-fg-subtle outline-none transition-colors focus:border-athena-400"
              disabled={isSubmitting}
            />
          </div>

          <p className="text-xs text-fg-muted">
            Encrypted at rest. Athena will not show the raw value again after you save it.
          </p>

          {error ? (
            <div className="flex items-start gap-2 rounded-lg border border-error/30 bg-error/10 px-3 py-2 text-xs text-error">
              <AlertCircle className="mt-0.5 h-4 w-4 shrink-0" />
              <span>{error}</span>
            </div>
          ) : null}
        </form>
      </StandardDialog>
    </div>
  )
}
