import LoadingSpinner from '@athena/frontend/LoadingSpinner'
import { useLocalTabs } from '@athena/frontend/useLocalTabs'
import { useEffect, useId, useMemo, useState } from 'react'
import { useSearchParams } from 'react-router-dom'
import {
  Bot,
  Cable,
  Code2,
  Pencil,
  Plus,
  Trash2,
} from 'lucide-react'

import { formatApiErrorMessage } from '@/api/client'
import {
  useCreateInferenceConnection,
  useCreateTeamModel,
  useDeleteTeamModel,
  useDeleteInferenceConnection,
  useInferenceConnections,
  useCurrentUser,
  useMyTeams,
  useTeamModels,
  useUpdateTeamModel,
  useUpdateInferenceConnectionRoutes,
} from '@/api/hooks'
import DialogSelect from '@/components/ui/DialogSelect'
import DialogMultiSelect from '@/components/ui/DialogMultiSelect'
import CenteredLoader from '@/components/ui/CenteredLoader'
import CollectionState from '@/components/ui/CollectionState'
import { PanelItemChip, PanelItemRow } from '@/components/ui/PanelItemRow'
import StandardDialog from '@/components/ui/StandardDialog'
import { TeamApiKeysSection } from '@/components/settings/TeamApiKeysSection'
import type {
  CreateInferenceConnectionRequest,
  InferenceAdapter,
  InferenceConnection,
  InferenceConnectionAuthMode,
  RouteThinking,
  TeamModel,
  UpdateInferenceConnectionRoutesRequest,
} from '@/types'

type DeveloperTab = 'models' | 'connections' | 'api_keys'
type CreatableAuthMode = CreateInferenceConnectionRequest['auth_mode']

interface ConnectionRouteDraft {
  modelId: string
  adapter: InferenceAdapter | null
  thinkingOptions?: RouteThinking[]
}

const AUTH_MODE_OPTIONS: Array<{ value: CreatableAuthMode; label: string }> = [
  { value: 'bearer', label: 'Bearer token' },
  { value: 'api_key_header', label: 'API key header' },
  { value: 'none', label: 'No authentication' },
]

const ADAPTER_OPTIONS: Array<{ value: InferenceAdapter; label: string }> = [
  { value: 'anthropic_messages', label: 'Anthropic Messages' },
  { value: 'openai_responses', label: 'OpenAI Responses' },
  { value: 'openai_chat_completions', label: 'OpenAI Chat Completions' },
]

function scopeDescription(scope: 'installation' | 'team') {
  return scope === 'installation'
    ? 'Available across this Athena installation.'
    : 'Owned by this team.'
}

function authModeLabel(mode: InferenceConnectionAuthMode) {
  switch (mode) {
    case 'none':
      return 'No authentication'
    case 'bearer':
      return 'Bearer token'
    case 'api_key_header':
      return 'API key header'
  }
}

function ModelCatalogItem({
  model,
  onEdit,
  onDelete,
}: {
  model: TeamModel
  onEdit: (model: TeamModel) => void
  onDelete: (model: TeamModel) => void
}) {
  const selectableRoutes = model.routes.filter((route) => route.selectable)
  const connectionNames = [...new Set(
    selectableRoutes.map((route) => route.connection.name),
  )]

  return (
    <PanelItemRow
      icon={<Bot className="h-4 w-4 text-fg-muted" />}
      title={model.label}
      metadata={(
        <>
          <span className="font-mono">{model.model_key}</span>
          {connectionNames.length > 0 ? ` · ${connectionNames.join(' · ')}` : null}
        </>
      )}
      actions={model.scope === 'team' ? (
        <>
          <button type="button" className="btn-ghost btn-icon btn-sm" onClick={() => onEdit(model)} aria-label={`Edit model ${model.label}`}>
            <Pencil className="h-4 w-4" />
          </button>
          <button type="button" className="btn-ghost btn-icon btn-sm text-error hover:bg-error/10" onClick={() => onDelete(model)} aria-label={`Delete model ${model.label}`}>
            <Trash2 className="h-4 w-4" />
          </button>
        </>
      ) : undefined}
    />
  )
}

function ModelDialog({
  model,
  open,
  onClose,
}: {
  model: TeamModel | null
  open: boolean
  onClose: () => void
}) {
  const formId = useId()
  const createModel = useCreateTeamModel()
  const updateModel = useUpdateTeamModel()
  const mutationPending = createModel.isPending || updateModel.isPending
  const [modelKey, setModelKey] = useState(model?.model_key ?? '')
  const [label, setLabel] = useState(model?.label ?? '')
  const [description, setDescription] = useState(model?.description ?? '')
  const [contextWindow, setContextWindow] = useState(String(model?.context_window_tokens ?? 200000))
  const [compactAt, setCompactAt] = useState(String(model?.auto_compact_input_tokens ?? 160000))
  const [submitError, setSubmitError] = useState<string | null>(null)
  const context = Number(contextWindow)
  const compact = Number(compactAt)
  const canSubmit = Boolean(
    (model || modelKey.trim())
    && label.trim()
    && Number.isInteger(context)
    && Number.isInteger(compact)
    && context > 0
    && compact > 0
    && compact < context,
  )

  useEffect(() => {
    setModelKey(model?.model_key ?? '')
    setLabel(model?.label ?? '')
    setDescription(model?.description ?? '')
    setContextWindow(String(model?.context_window_tokens ?? 200000))
    setCompactAt(String(model?.auto_compact_input_tokens ?? 160000))
    setSubmitError(null)
  }, [model, open])

  const submit = async (event: React.FormEvent) => {
    event.preventDefault()
    if (!canSubmit) return
    const fields = {
      label: label.trim(),
      ...(description.trim() ? { description: description.trim() } : {}),
      context_window_tokens: context,
      auto_compact_input_tokens: compact,
    }
    try {
      setSubmitError(null)
      if (model) {
        await updateModel.mutateAsync({ modelId: model.id, request: fields })
      } else {
        await createModel.mutateAsync({ model_key: modelKey.trim(), ...fields })
      }
      onClose()
    } catch (error) {
      setSubmitError(formatApiErrorMessage(error, `Failed to ${model ? 'update' : 'create'} model.`))
    }
  }

  return (
    <StandardDialog
      open={open}
      title={model ? 'Edit model' : 'Add model'}
      description={model ? 'Update this team model’s display and context policy.' : 'Add the model ID your endpoint accepts. Set its thinking options when you add or edit a connection.'}
      icon={<Bot className="h-4 w-4" />}
      size="lg"
      onClose={() => { if (!mutationPending) onClose() }}
      footer={(
        <>
          <button type="button" className="btn-secondary btn-sm" disabled={mutationPending} onClick={onClose}>Cancel</button>
          <button type="submit" form={formId} className="btn-primary btn-sm disabled:opacity-50" disabled={!canSubmit || mutationPending}>
            {mutationPending ? 'Saving...' : model ? 'Save model' : 'Add model'}
          </button>
        </>
      )}
    >
      <form id={formId} onSubmit={submit} className="space-y-3">
        <div>
          <label htmlFor="model-key" className="mb-1 block text-sm text-fg-muted">Model ID</label>
          <input id="model-key" value={modelKey} disabled={Boolean(model)} onChange={(event) => setModelKey(event.target.value)} placeholder="model-id" className="w-full rounded border border-line bg-bg px-3 py-2 font-mono text-sm text-fg placeholder:text-fg-subtle focus:border-athena-400 focus:outline-none disabled:opacity-60" />
          <p className="mt-1 text-xs text-fg-subtle">Sent unchanged to every endpoint serving this model. It cannot be renamed.</p>
        </div>
        <div>
          <label htmlFor="model-label" className="mb-1 block text-sm text-fg-muted">Label</label>
          <input id="model-label" value={label} onChange={(event) => setLabel(event.target.value)} className="w-full rounded border border-line bg-bg px-3 py-2 text-sm text-fg focus:border-athena-400 focus:outline-none" />
        </div>
        <div>
          <label htmlFor="model-description" className="mb-1 block text-sm text-fg-muted">Description</label>
          <textarea id="model-description" value={description} onChange={(event) => setDescription(event.target.value)} rows={2} className="w-full rounded border border-line bg-bg px-3 py-2 text-sm text-fg focus:border-athena-400 focus:outline-none" />
        </div>
        <div className="grid grid-cols-2 gap-3">
          <div>
            <label htmlFor="model-context" className="mb-1 block text-sm text-fg-muted">Context tokens</label>
            <input id="model-context" type="number" min={1} value={contextWindow} onChange={(event) => setContextWindow(event.target.value)} className="w-full rounded border border-line bg-bg px-3 py-2 font-mono text-sm text-fg focus:border-athena-400 focus:outline-none" />
          </div>
          <div>
            <label htmlFor="model-compact" className="mb-1 block text-sm text-fg-muted">Compact at</label>
            <input id="model-compact" type="number" min={1} value={compactAt} onChange={(event) => setCompactAt(event.target.value)} className="w-full rounded border border-line bg-bg px-3 py-2 font-mono text-sm text-fg focus:border-athena-400 focus:outline-none" />
          </div>
        </div>
        {submitError ? <div className="rounded-lg border border-error/30 bg-error/10 px-3 py-2 text-xs text-error">{submitError}</div> : null}
      </form>
    </StandardDialog>
  )
}

function DeleteModelDialog({ model, open, onClose }: { model: TeamModel; open: boolean; onClose: () => void }) {
  const deleteModel = useDeleteTeamModel()
  const [error, setError] = useState<string | null>(null)
  const remove = async () => {
    try {
      setError(null)
      await deleteModel.mutateAsync(model.id)
      onClose()
    } catch (cause) {
      setError(formatApiErrorMessage(cause, 'Failed to delete model.'))
    }
  }
  return (
    <StandardDialog
      open={open}
      title="Delete model"
      description="Deactivate this model and its routes; agents and usage remain."
      icon={<Trash2 className="h-4 w-4" />}
      tone="danger"
      size="lg"
      role="alertdialog"
      onClose={() => { if (!deleteModel.isPending) onClose() }}
      footer={(
        <>
          <button type="button" className="btn-secondary btn-sm" disabled={deleteModel.isPending} onClick={onClose}>Cancel</button>
          <button type="button" className="btn-danger btn-sm" disabled={deleteModel.isPending} onClick={() => void remove()}>{deleteModel.isPending ? 'Deleting...' : 'Delete model'}</button>
        </>
      )}
    >
      <div className="space-y-3">
        <p className="truncate text-sm font-medium text-fg" title={model.label}>
          {model.label}
        </p>
        {error ? <div className="rounded-lg border border-error/30 bg-error/10 px-3 py-2 text-xs text-error">{error}</div> : null}
      </div>
    </StandardDialog>
  )
}

function CatalogTab() {
  const modelsQuery = useTeamModels({ includeUnavailable: true })
  const { data, isLoading, error } = modelsQuery
  const [dialogOpen, setDialogOpen] = useState(false)
  const [editTarget, setEditTarget] = useState<TeamModel | null>(null)
  const [deleteTarget, setDeleteTarget] = useState<TeamModel | null>(null)
  const models = data?.models ?? []

  return (
    <div className="space-y-4">
      <div className="flex items-start justify-between gap-4">
        <p className="text-sm text-fg-muted">
          Models define the model identities your team can use across Athena.
        </p>
        <button type="button" className="btn-primary btn-sm flex shrink-0 items-center gap-1.5" onClick={() => { setEditTarget(null); setDialogOpen(true) }}>
          <Plus className="h-3.5 w-3.5" /> Add model
        </button>
      </div>

      {isLoading && data === undefined ? (
        <CenteredLoader className="min-h-40" />
      ) : error && data === undefined ? (
        <CollectionState
          kind="error"
          title="Failed to load the model catalog."
          description={error instanceof Error && error.message ? error.message : undefined}
          onRetry={() => modelsQuery.refetch()}
        />
      ) : models.length === 0 ? (
        <CollectionState kind="empty" icon={Bot} title="No models are configured." />
      ) : <div className="space-y-2">
        {models.map((model) => (
          <ModelCatalogItem
            key={model.id}
            model={model}
            onEdit={(target) => { setEditTarget(target); setDialogOpen(true) }}
            onDelete={setDeleteTarget}
          />
        ))}
      </div>}
      <ModelDialog model={editTarget} open={dialogOpen} onClose={() => setDialogOpen(false)} />
      {deleteTarget ? (
        <DeleteModelDialog
          model={deleteTarget}
          open
          onClose={() => setDeleteTarget(null)}
        />
      ) : null}
    </div>
  )
}

function ConnectionRoutesFields({
  models,
  routes,
  onChange,
  disabled,
  loading,
  loadError,
}: {
  models: TeamModel[]
  routes: ConnectionRouteDraft[]
  onChange: (routes: ConnectionRouteDraft[]) => void
  disabled: boolean
  loading: boolean
  loadError: boolean
}) {
  const adapters = new Set(routes.map((route) => route.adapter).filter(Boolean))
  const sharedAdapter = adapters.size === 1 ? [...adapters][0] ?? null : null
  const protocolPlaceholder = adapters.size > 1 ? 'Mixed protocols' : 'Select a protocol'

  return (
    <div className="space-y-3">
      <div>
        <label htmlFor="connection-models" className="mb-1 block text-sm text-fg-muted">Models</label>
        <DialogMultiSelect
          id="connection-models"
          values={routes.map((route) => route.modelId)}
          options={models.map((model) => ({ value: model.id, label: model.label }))}
          placeholder={loading ? <LoadingSpinner label="Loading models" /> : loadError ? 'Failed to load models' : models.length === 0 ? 'No models configured' : 'Select models'}
          disabled={disabled || loading || loadError || models.length === 0}
          onChange={(values) => {
            const next = values.map((modelId) => routes.find((route) => route.modelId === modelId) ?? ({
              modelId,
              adapter: sharedAdapter,
            }))
            onChange(next)
          }}
          renderOption={(option) => {
            const model = models.find((item) => item.id === option.value)
            return (
              <span className="flex min-w-0 items-center gap-2">
                <span className="min-w-0 flex-1 truncate">{option.label}</span>
                {model?.scope === 'installation' ? (
                  <span
                    className="shrink-0 text-[11px] text-fg-subtle"
                    title={scopeDescription(model.scope)}
                  >
                    Platform
                  </span>
                ) : null}
              </span>
            )
          }}
          renderValue={(selected) => (
            <span className="block min-w-0 truncate">
              {selected.length === 1 ? selected[0]?.label : `${selected.length} models selected`}
            </span>
          )}
        />
        <p className="mt-1 text-xs text-fg-subtle">
          Choose the Athena models this connection can serve. Model identity is shared across connections.
        </p>
      </div>

      <div>
        <label htmlFor="connection-adapter" className="mb-1 block text-sm text-fg-muted">
          Protocol
        </label>
        <DialogSelect
          id="connection-adapter"
          value={sharedAdapter}
          options={ADAPTER_OPTIONS}
          placeholder={protocolPlaceholder}
          onChange={(value) => onChange(routes.map((route) => ({
            ...route,
            adapter: value as InferenceAdapter,
            thinkingOptions: value === route.adapter ? route.thinkingOptions : undefined,
          })))}
          disabled={disabled || routes.length === 0}
        />
        <p className="mt-1 text-xs text-fg-subtle">
          The request protocol used by this connection. It applies to every selected model.
        </p>
      </div>

      {routes.map((route) => route.adapter && (
        <RouteThinkingFields
          key={`${route.modelId}:${route.adapter}`}
          modelLabel={models.find((model) => model.id === route.modelId)?.label ?? route.modelId}
          adapter={route.adapter}
          options={route.thinkingOptions ?? []}
          disabled={disabled}
          onChange={(thinkingOptions) => onChange(routes.map((item) =>
            item.modelId === route.modelId ? { ...item, thinkingOptions } : item,
          ))}
        />
      ))}
    </div>
  )
}

function RouteThinkingFields({ modelLabel, adapter, options, disabled, onChange }: {
  modelLabel: string
  adapter: InferenceAdapter
  options: RouteThinking[]
  disabled: boolean
  onChange: (options: RouteThinking[]) => void
}) {
  const id = useId()
  const [kind, setKind] = useState(options[0] && 'budget_tokens' in options[0] ? 'budget' : 'effort')
  const [text, setText] = useState(() => options.map((option) =>
    'effort' in option ? option.effort : option.budget_tokens,
  ).join(', '))
  const isBudget = kind === 'budget'
  const [invalidBudget, setInvalidBudget] = useState(false)

  const update = (nextText: string, nextKind: string) => {
    setText(nextText)
    setKind(nextKind)
    const choices = nextText.split(',').map((part) => part.trim()).filter(Boolean)
    const invalid = nextKind === 'budget' && choices.some((value) =>
      !/^\d+$/.test(value) || Number(value) < 1024 || Number(value) > 63999,
    )
    setInvalidBudget(invalid)
    if (invalid) return
    onChange(choices.map((value) => nextKind === 'budget'
      ? { budget_tokens: Number(value) }
      : { effort: value },
    ))
  }

  return (
    <div>
      <div className="mb-1 flex items-center justify-between gap-2">
        <label htmlFor={id} className="text-sm text-fg-muted">{modelLabel}</label>
        {adapter === 'anthropic_messages' && (
          <div>
            <label htmlFor={`${id}-kind`} className="sr-only">Thinking control for {modelLabel}</label>
            <DialogSelect
              id={`${id}-kind`}
              appearance="toolbar"
              value={kind}
              options={[{ value: 'effort', label: 'Effort' }, { value: 'budget', label: 'Token budget' }]}
              onChange={(value) => update(text, value)}
              disabled={disabled}
            />
          </div>
        )}
      </div>
      <input
        id={id}
        value={text}
        onChange={(event) => update(event.target.value, kind)}
        ref={(input) => input?.setCustomValidity(invalidBudget ? 'Enter whole token counts from 1024 to 63999.' : '')}
        placeholder={isBudget ? 'Token budget. e.g. 4096, 8192' : 'Effort. e.g. low, high'}
        spellCheck={false}
        disabled={disabled}
        className="w-full rounded border border-line bg-bg px-3 py-2 font-mono text-sm text-fg placeholder:text-fg-subtle focus:border-athena-400 focus:outline-none"
      />
    </div>
  )
}

function ConnectionItem({
  connection,
  onEdit,
  onDelete,
}: {
  connection: InferenceConnection
  onEdit: (connection: InferenceConnection) => void
  onDelete: (connection: InferenceConnection) => void
}) {
  const readOnly = connection.scope === 'installation' || connection.read_only
  const authLabel = connection.auth_header_name || authModeLabel(connection.auth_mode)
  const routeCount = `${connection.routes.length} ${connection.routes.length === 1 ? 'model' : 'models'}`
  const connectionSummary = connection.scope === 'installation'
    ? routeCount
    : `${authLabel} · ${routeCount}`
  const lastUsed = connection.last_used_at
    ? `Last used ${new Date(connection.last_used_at).toLocaleDateString()}`
    : null

  return (
    <PanelItemRow
      icon={<Cable className="h-4 w-4 text-fg-muted" />}
      title={connection.name}
      chips={(
        <>
          {!connection.is_active ? <PanelItemChip tone="danger">Inactive</PanelItemChip> : null}
          {connection.auth_mode !== 'none' && !connection.credential_configured ? (
            <PanelItemChip tone="danger">Credential missing</PanelItemChip>
          ) : null}
        </>
      )}
      metadata={(
        <>
          {connection.endpoint_url ? (
            <>
              <span className="font-mono" title={connection.endpoint_url}>{connection.endpoint_url}</span>
              {' · '}
            </>
          ) : null}
          {connectionSummary}
          {lastUsed ? ` · ${lastUsed}` : null}
        </>
      )}
      actions={!readOnly ? (
        <>
          <button
            type="button"
            onClick={() => onEdit(connection)}
            className="btn-ghost btn-icon btn-sm"
            title={`Edit connection ${connection.name}`}
            aria-label={`Edit connection ${connection.name}`}
          >
            <Pencil className="h-4 w-4" />
          </button>
          <button
            type="button"
            onClick={() => onDelete(connection)}
            className="btn-ghost btn-icon btn-sm text-error hover:bg-error/10"
            title={`Delete connection ${connection.name}`}
            aria-label={`Delete connection ${connection.name}`}
          >
            <Trash2 className="h-4 w-4" />
          </button>
        </>
      ) : undefined}
    />
  )
}

function AddConnectionDialog({
  open,
  onClose,
}: {
  open: boolean
  onClose: () => void
}) {
  const formId = useId()
  const createConnection = useCreateInferenceConnection()
  const modelsQuery = useTeamModels({ includeUnavailable: true, enabled: open })
  const models = modelsQuery.data?.models ?? []
  const [name, setName] = useState('')
  const [endpointUrl, setEndpointUrl] = useState('')
  const [authMode, setAuthMode] = useState<CreatableAuthMode>('bearer')
  const [authHeaderName, setAuthHeaderName] = useState('x-api-key')
  const [credential, setCredential] = useState('')
  const [routes, setRoutes] = useState<ConnectionRouteDraft[]>([])
  const [submitError, setSubmitError] = useState<string | null>(null)

  const needsCredential = authMode !== 'none'
  const canSubmit = Boolean(
    name.trim()
    && endpointUrl.trim()
    && routes.length > 0
    && routes.every((route) => route.adapter)
    && (!needsCredential || credential.trim())
    && (authMode !== 'api_key_header' || authHeaderName.trim()),
  )

  const reset = () => {
    setName('')
    setEndpointUrl('')
    setAuthMode('bearer')
    setAuthHeaderName('x-api-key')
    setCredential('')
    setRoutes([])
    setSubmitError(null)
  }

  const handleSubmit = async (event: React.FormEvent) => {
    event.preventDefault()
    if (!canSubmit) return

    const request: CreateInferenceConnectionRequest = {
      name: name.trim(),
      endpoint_url: endpointUrl.trim(),
      auth_mode: authMode,
      ...(authMode === 'api_key_header'
        ? { auth_header_name: authHeaderName.trim() }
        : {}),
      ...(needsCredential ? { credential: credential.trim() } : {}),
      routes: routes.map((route) => ({
        model_id: route.modelId,
        adapter: route.adapter as InferenceAdapter,
        ...(route.thinkingOptions && { thinking_options: route.thinkingOptions }),
      })),
    }

    try {
      setSubmitError(null)
      await createConnection.mutateAsync(request)
      onClose()
    } catch (error) {
      setSubmitError(formatApiErrorMessage(error, 'Failed to add connection.'))
    }
  }

  return (
    <StandardDialog
      open={open}
      title="Add connection"
      description="Connect one endpoint and expose one or more models through it."
      icon={<Cable className="h-4 w-4" />}
      size="lg"
      onClose={() => {
        if (!createConnection.isPending) onClose()
      }}
      onExited={reset}
      footer={(
        <>
          <button
            type="button"
            className="btn-secondary btn-sm"
            disabled={createConnection.isPending}
            onClick={onClose}
          >
            Cancel
          </button>
          <button
            type="submit"
            form={formId}
            className="btn-primary btn-sm disabled:opacity-50"
            disabled={!canSubmit || createConnection.isPending}
            aria-busy={createConnection.isPending}
          >
            {createConnection.isPending ? (
              <>
                <LoadingSpinner label="Adding connection" tone="current" decorative />
                Adding...
              </>
            ) : 'Add connection'}
          </button>
        </>
      )}
    >
      <form id={formId} onSubmit={handleSubmit} className="space-y-3">
        <ConnectionRoutesFields
          models={models}
          routes={routes}
          onChange={setRoutes}
          disabled={createConnection.isPending}
          loading={modelsQuery.isLoading && modelsQuery.data === undefined}
          loadError={Boolean(modelsQuery.error) && modelsQuery.data === undefined}
        />
        <div>
          <label htmlFor="connection-name" className="mb-1 block text-sm text-fg-muted">Name</label>
          <input
            id="connection-name"
            type="text"
            value={name}
            onChange={(event) => setName(event.target.value)}
            placeholder="Acme inference"
            className="w-full rounded border border-line bg-bg px-3 py-2 text-sm text-fg placeholder:text-fg-subtle focus:border-athena-400 focus:outline-none"
          />
          <p className="mt-1 text-xs text-fg-subtle">
            Permanent team identifier used by workflows. It cannot be renamed or reused.
          </p>
        </div>
        <div>
          <label htmlFor="connection-endpoint" className="mb-1 block text-sm text-fg-muted">Endpoint URL</label>
          <input
            id="connection-endpoint"
            type="url"
            value={endpointUrl}
            onChange={(event) => setEndpointUrl(event.target.value)}
            placeholder="https://inference.example.com/v1/chat/completions"
            className="w-full rounded border border-line bg-bg px-3 py-2 font-mono text-sm text-fg placeholder:text-fg-subtle focus:border-athena-400 focus:outline-none"
          />
        </div>
        <div>
          <label htmlFor="connection-auth-mode" className="mb-1 block text-sm text-fg-muted">Authentication</label>
          <DialogSelect
            id="connection-auth-mode"
            value={authMode}
            options={AUTH_MODE_OPTIONS}
            onChange={(value) => setAuthMode(value as CreatableAuthMode)}
            disabled={createConnection.isPending}
          />
        </div>
        {authMode === 'api_key_header' ? (
          <div>
            <label htmlFor="connection-auth-header" className="mb-1 block text-sm text-fg-muted">Header name</label>
            <input
              id="connection-auth-header"
              type="text"
              value={authHeaderName}
              onChange={(event) => setAuthHeaderName(event.target.value)}
              placeholder="x-api-key"
              className="w-full rounded border border-line bg-bg px-3 py-2 font-mono text-sm text-fg placeholder:text-fg-subtle focus:border-athena-400 focus:outline-none"
            />
          </div>
        ) : null}
        {needsCredential ? (
          <div>
            <label htmlFor="connection-credential" className="mb-1 block text-sm text-fg-muted">Credential</label>
            <input
              id="connection-credential"
              type="password"
              autoComplete="new-password"
              value={credential}
              onChange={(event) => setCredential(event.target.value)}
              placeholder="Paste credential"
              className="w-full rounded border border-line bg-bg px-3 py-2 font-mono text-sm text-fg placeholder:text-fg-subtle focus:border-athena-400 focus:outline-none"
            />
            <p className="mt-1 text-xs text-fg-subtle">
              Write only. Athena stores this credential encrypted and never returns it.
            </p>
          </div>
        ) : null}
        {submitError ? (
          <div className="rounded-lg border border-error/30 bg-error/10 px-3 py-2 text-xs text-error">
            {submitError}
          </div>
        ) : null}
      </form>
    </StandardDialog>
  )
}

function EditConnectionDialog({
  connection,
  open,
  onClose,
  onExited,
}: {
  connection: InferenceConnection
  open: boolean
  onClose: () => void
  onExited: () => void
}) {
  const formId = useId()
  const updateRoutes = useUpdateInferenceConnectionRoutes()
  const modelsQuery = useTeamModels({ includeUnavailable: true, enabled: open })
  const models = modelsQuery.data?.models ?? []
  const initialRoutes = useMemo(() => connection.routes.map((route) => ({
    modelId: route.model.id,
    adapter: route.adapter,
    thinkingOptions: route.thinking_options,
  })), [connection.routes])
  const [routes, setRoutes] = useState<ConnectionRouteDraft[]>(initialRoutes)
  const [submitError, setSubmitError] = useState<string | null>(null)
  const canSubmit = routes.length > 0
    && routes.every((route) => route.adapter)

  const handleSubmit = async (event: React.FormEvent) => {
    event.preventDefault()
    if (!canSubmit) return
    const request: UpdateInferenceConnectionRoutesRequest = {
      routes: routes.map((route) => ({
        model_id: route.modelId,
        adapter: route.adapter as InferenceAdapter,
        ...(route.thinkingOptions && { thinking_options: route.thinkingOptions }),
      })),
    }
    try {
      setSubmitError(null)
      await updateRoutes.mutateAsync({ connectionId: connection.id, request })
      onClose()
    } catch (error) {
      setSubmitError(formatApiErrorMessage(error, 'Failed to update model routes.'))
    }
  }

  return (
    <StandardDialog
      open={open}
      title={`Edit models for ${connection.name}`}
      description="Choose the models this connection exposes. Its endpoint and credential will not change."
      icon={<Pencil className="h-4 w-4" />}
      size="lg"
      onClose={() => {
        if (!updateRoutes.isPending) onClose()
      }}
      onExited={onExited}
      footer={(
        <>
          <button
            type="button"
            className="btn-secondary btn-sm"
            disabled={updateRoutes.isPending}
            onClick={onClose}
          >
            Cancel
          </button>
          <button
            type="submit"
            form={formId}
            className="btn-primary btn-sm disabled:opacity-50"
            disabled={!canSubmit || updateRoutes.isPending}
          >
            {updateRoutes.isPending ? 'Saving...' : 'Save models'}
          </button>
        </>
      )}
    >
      <form id={formId} onSubmit={handleSubmit} className="space-y-3">
        <ConnectionRoutesFields
          models={models}
          routes={routes}
          onChange={setRoutes}
          disabled={updateRoutes.isPending}
          loading={modelsQuery.isLoading && modelsQuery.data === undefined}
          loadError={Boolean(modelsQuery.error) && modelsQuery.data === undefined}
        />
        {submitError ? (
          <div className="rounded-lg border border-error/30 bg-error/10 px-3 py-2 text-xs text-error">
            {submitError}
          </div>
        ) : null}
      </form>
    </StandardDialog>
  )
}

function DeleteConnectionDialog({
  connection,
  open,
  onClose,
  onExited,
}: {
  connection: InferenceConnection
  open: boolean
  onClose: () => void
  onExited: () => void
}) {
  const deleteConnection = useDeleteInferenceConnection()
  const [deleteError, setDeleteError] = useState<string | null>(null)

  const handleDelete = async () => {
    try {
      setDeleteError(null)
      await deleteConnection.mutateAsync(connection.id)
      onClose()
    } catch (error) {
      setDeleteError(formatApiErrorMessage(error, 'Failed to delete connection.'))
    }
  }

  return (
    <StandardDialog
      open={open}
      title="Delete inference connection"
      description="Disable this connection from serving model routes while preserving its name."
      icon={<Trash2 className="h-4 w-4" />}
      tone="danger"
      size="lg"
      role="alertdialog"
      onClose={() => {
        if (!deleteConnection.isPending) onClose()
      }}
      onExited={() => {
        setDeleteError(null)
        onExited()
      }}
      footer={(
        <>
          <button
            type="button"
            className="btn-secondary btn-sm"
            disabled={deleteConnection.isPending}
            onClick={onClose}
          >
            Cancel
          </button>
          <button
            type="button"
            className="btn-danger btn-sm"
            disabled={deleteConnection.isPending}
            onClick={() => void handleDelete()}
          >
            {deleteConnection.isPending ? 'Deleting...' : 'Delete connection'}
          </button>
        </>
      )}
    >
      <div className="space-y-3">
        <p className="truncate text-sm font-medium text-fg" title={connection.name}>
          {connection.name}
        </p>
        {deleteError ? (
          <div className="rounded-lg border border-error/30 bg-error/10 px-3 py-2 text-xs text-error">
            {deleteError}
          </div>
        ) : null}
      </div>
    </StandardDialog>
  )
}

function ConnectionsTab() {
  const connectionsQuery = useInferenceConnections()
  const { data, isLoading, error } = connectionsQuery
  const [addDialogOpen, setAddDialogOpen] = useState(false)
  const [editTarget, setEditTarget] = useState<InferenceConnection | null>(null)
  const [editDialogOpen, setEditDialogOpen] = useState(false)
  const [deleteTarget, setDeleteTarget] = useState<InferenceConnection | null>(null)
  const [deleteDialogOpen, setDeleteDialogOpen] = useState(false)

  return (
    <div className="space-y-4">
      <div className="flex items-start justify-between gap-4">
        <p className="text-sm text-fg-muted">
          Connections define where inference runs and which team credential it uses.
        </p>
        <button
          type="button"
          className="btn-primary btn-sm flex shrink-0 items-center gap-1.5"
          onClick={() => setAddDialogOpen(true)}
        >
          <Plus className="h-3.5 w-3.5" />
          Add connection
        </button>
      </div>

      {isLoading && data === undefined ? (
        <CenteredLoader className="min-h-40" />
      ) : error && data === undefined ? (
        <CollectionState kind="error" title="Failed to load inference connections." onRetry={() => connectionsQuery.refetch()} />
      ) : !data?.connections.length ? (
        <CollectionState kind="empty" icon={Cable} title="No inference connections configured." />
      ) : (
        <div className="space-y-2">
          {data.connections.map((connection) => (
            <ConnectionItem
              key={connection.id}
              connection={connection}
              onEdit={(target) => {
                setEditTarget(target)
                setEditDialogOpen(true)
              }}
              onDelete={(target) => {
                setDeleteTarget(target)
                setDeleteDialogOpen(true)
              }}
            />
          ))}
        </div>
      )}

      <AddConnectionDialog
        open={addDialogOpen}
        onClose={() => setAddDialogOpen(false)}
      />

      {editTarget ? (
        <EditConnectionDialog
          key={editTarget.id}
          connection={editTarget}
          open={editDialogOpen}
          onClose={() => setEditDialogOpen(false)}
          onExited={() => setEditTarget(null)}
        />
      ) : null}

      {deleteTarget ? (
        <DeleteConnectionDialog
          connection={deleteTarget}
          open={deleteDialogOpen}
          onClose={() => setDeleteDialogOpen(false)}
          onExited={() => setDeleteTarget(null)}
        />
      ) : null}
    </div>
  )
}

function ApiKeysTab() {
  const { data: user } = useCurrentUser()
  const teamsQuery = useMyTeams()
  const teams = teamsQuery.data
  const activeTeam = useMemo(
    () => teams?.find((team) => team.id === user?.selected_team_id)
      ?? teams?.find((team) => team.is_selected)
      ?? null,
    [teams, user?.selected_team_id],
  )

  if (teams === undefined && teamsQuery.isLoading) {
    return <CenteredLoader className="min-h-40" />
  }

  if (teams === undefined && teamsQuery.isError) {
    return (
      <CollectionState
        kind="error"
        title="Unable to load team."
        onRetry={() => teamsQuery.refetch()}
      />
    )
  }

  if (!activeTeam || !activeTeam.capabilities.can_view_api_credentials) {
    return null
  }

  return (
    <TeamApiKeysSection
      teamId={activeTeam.id}
      canManage={activeTeam.capabilities.can_manage_api_credentials === true}
    />
  )
}

export default function AgentsSection() {
  const [searchParams, setSearchParams] = useSearchParams()
  const userQuery = useCurrentUser()
  const user = userQuery.data
  const { data: teams = [] } = useMyTeams()
  const activeTeam = teams.find((team) => team.is_selected) ?? teams[0]
  const canViewApiKeys = activeTeam?.capabilities.can_view_api_credentials === true

  const visibleTabs: DeveloperTab[] = canViewApiKeys
    ? ['models', 'connections', 'api_keys']
    : ['models', 'connections']

  const requestedSection = searchParams.get('section')
  const activeTab: DeveloperTab = requestedSection === 'connections'
    ? 'connections'
    : requestedSection === 'api_keys' && canViewApiKeys
      ? 'api_keys'
      : 'models'

  const setActiveTab = (tab: DeveloperTab) => {
    const next = new URLSearchParams(searchParams)
    next.set('section', tab)
    setSearchParams(next)
  }

  const tabs = useLocalTabs(activeTab, setActiveTab)

  const renderTeamSection = (section: DeveloperTab) => {
    if (user === undefined) {
      return userQuery.isError ? (
        <CollectionState
          kind="error"
          title="Unable to load account."
          onRetry={() => userQuery.refetch()}
        />
      ) : (
        <CenteredLoader className="min-h-48" />
      )
    }

    if (!user.selected_team_id) {
      return (
        <CollectionState
          kind="empty"
          icon={Code2}
          title="No active team selected."
        />
      )
    }

    if (section === 'models') return <CatalogTab />
    if (section === 'connections') return <ConnectionsTab />
    return <ApiKeysTab />
  }

  return (
    <div className="space-y-5">
      <div>
        <h2 className="flex items-center gap-2 font-medium text-fg-muted text-xl">
          <Code2 className="h-4 w-4" />
          Developer
        </h2>
        <p className="mt-1 text-xs text-fg-subtle">
          Manage models, inference connections, and API keys for your team.
        </p>
      </div>

      <div className="border-b border-line" {...tabs.listProps} aria-label="Developer settings">
        {visibleTabs.map((tab) => (
          <button
            key={tab}
            {...tabs.tabProps(tab)}
            className={`mr-6 border-b-2 px-0.5 pb-2 text-sm transition-colors ${
              activeTab === tab
                ? 'border-athena-400 text-fg'
                : 'border-transparent text-fg-muted hover:text-fg'
            }`}
          >
            {tab === 'models' ? 'Models' : tab === 'connections' ? 'Connections' : 'API Keys'}
          </button>
        ))}
      </div>

      <div {...tabs.panelProps(activeTab)}>
        {renderTeamSection(activeTab)}
      </div>
    </div>
  )
}
