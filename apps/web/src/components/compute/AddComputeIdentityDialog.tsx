import { useEffect, useRef, useState } from 'react'
import { Server } from 'lucide-react'

import { useCreateComputeIdentity, useCreateComputePool } from '@/api/hooks/compute'
import type {
  ComputePool,
  ComputePoolRecord,
  ComputePoolScope,
  ComputeRunnerBackendKind,
} from '@/types'
import StandardDialog from '../ui/StandardDialog'
import DialogSelect, { type DialogSelectOption } from '../ui/DialogSelect'
import { OneTimeTokenBlock } from './OneTimeTokenBlock'
import { ComputeEnrollmentCommands } from './ComputeEnrollmentCommands'

const BACKEND_OPTIONS: ComputeRunnerBackendKind[] = ['docker', 'kubernetes']
const DEFAULT_BACKENDS: ComputeRunnerBackendKind[] = ['docker']
const POOL_SCOPE_OPTIONS: DialogSelectOption[] = [
  { value: 'personal', label: 'personal' },
  { value: 'lab', label: 'lab' },
]

const CREATE_NEW_POOL_ID = '__create_new_pool__'

function defaultPoolId(pools: ComputePool[]): string {
  const personalDefault = pools.find(
    (pool) => pool.scope === 'personal' && pool.name === 'default',
  )
  return personalDefault?.id ?? pools[0]?.id ?? CREATE_NEW_POOL_ID
}

function poolSelectOptions(pools: ComputePool[]): DialogSelectOption[] {
  if (pools.length === 0) {
    return [
      { value: CREATE_NEW_POOL_ID, label: 'Create another pool...' },
    ]
  }
  return [
    ...pools.map((pool) => ({ value: pool.id, label: `${pool.scope} / ${pool.name}` })),
    { value: CREATE_NEW_POOL_ID, label: 'Create new pool...' },
  ]
}

interface AddComputeIdentityDialogProps {
  labId: string
  pools: ComputePool[]
  open: boolean
  onClose: () => void
}

/** Create a durable identity and reveal its enrollment token exactly once. */
export function AddComputeIdentityDialog({
  labId,
  pools,
  open,
  onClose,
}: AddComputeIdentityDialogProps) {
  const createMutation = useCreateComputeIdentity(labId)
  const createPoolMutation = useCreateComputePool(labId)
  const created = createMutation.data ?? null

  const [name, setName] = useState('')
  const [poolId, setPoolId] = useState<string | null>(null)
  const [newPoolName, setNewPoolName] = useState('')
  const [newPoolScope, setNewPoolScope] = useState<ComputePoolScope>('personal')
  const [daemonEnabled, setDaemonEnabled] = useState(true)
  const [backends, setBackends] = useState<ComputeRunnerBackendKind[]>(DEFAULT_BACKENDS)

  const resetRef = useRef(createMutation.reset)
  resetRef.current = createMutation.reset
  const resetPoolRef = useRef(createPoolMutation.reset)
  resetPoolRef.current = createPoolMutation.reset
  useEffect(() => () => {
    resetRef.current()
    resetPoolRef.current()
  }, [])

  const resetForm = () => {
    createMutation.reset()
    createPoolMutation.reset()
    setName('')
    setPoolId(null)
    setNewPoolName('')
    setNewPoolScope('personal')
    setDaemonEnabled(true)
    setBackends(DEFAULT_BACKENDS)
  }

  const resolvedPoolId = poolId ?? defaultPoolId(pools)
  const creatingNewPool = resolvedPoolId === CREATE_NEW_POOL_ID
  const newPoolNameValue = newPoolName.trim()
  const hasCapability = daemonEnabled || backends.length > 0
  const canCreate = hasCapability && (!creatingNewPool || newPoolNameValue.length > 0)
  const isSubmitting = createMutation.isPending || createPoolMutation.isPending

  const toggleBackend = (backend: ComputeRunnerBackendKind) => {
    setBackends((current) => current.includes(backend)
      ? current.filter((candidate) => candidate !== backend)
      : [...current, backend])
  }

  const createIdentity = (computePoolId: string) => {
    const identityName = name.trim()
    createMutation.mutate({
      ...(identityName ? { name: identityName } : {}),
      compute_pool_id: computePoolId,
      daemon_enabled: daemonEnabled,
      allowed_backends: backends,
    })
  }

  const handleCreate = async () => {
    if (creatingNewPool) {
      let pool: ComputePoolRecord
      try {
        pool = await createPoolMutation.mutateAsync({
          name: newPoolNameValue,
          scope: newPoolScope,
        })
      } catch {
        return
      }
      createIdentity(pool.id)
      return
    }
    createIdentity(resolvedPoolId)
  }

  return (
    <StandardDialog
      open={open}
      tone={created ? 'success' : 'athena'}
      size="xl"
      icon={<Server className="h-4 w-4" />}
      title={created ? `Compute identity ${created.name} created` : 'Create compute identity'}
      onClose={onClose}
      onExited={resetForm}
      footer={created ? (
        <button type="button" className="btn-secondary btn-sm" onClick={onClose}>Done</button>
      ) : (
        <>
          <button type="button" className="btn-ghost btn-sm" onClick={onClose}>Cancel</button>
          <button
            type="button"
            className="btn-primary btn-sm disabled:opacity-50"
            onClick={() => { void handleCreate() }}
            disabled={isSubmitting || !canCreate}
          >
            {isSubmitting ? 'Creating…' : 'Create compute identity'}
          </button>
        </>
      )}
    >
      {created ? (
        <div className="space-y-3">
          <p className="text-sm text-fg-muted">Copy the token now. It won&apos;t be shown again.</p>
          <OneTimeTokenBlock token={created.token ?? ''} />
          <p className="text-sm text-fg-muted">Then enroll endpoints from any machine:</p>
          <ComputeEnrollmentCommands
            computeToken={created.token ?? ''}
            daemonEnabled={created.daemon_enabled}
            backends={created.allowed_backends}
          />
        </div>
      ) : (
        <div className="space-y-3">
          <div>
            <label htmlFor="compute-identity-name" className="mb-1 block text-sm text-fg-muted">
              Name (optional)
            </label>
            <input
              id="compute-identity-name"
              type="text"
              value={name}
              onChange={(event) => setName(event.target.value)}
              placeholder="gpu-fleet"
              maxLength={255}
              className="w-full rounded border border-line bg-bg px-3 py-2 font-mono text-sm text-fg placeholder:text-fg-subtle outline-none transition-colors focus:border-athena-400"
              autoCapitalize="off"
              autoCorrect="off"
              spellCheck={false}
              disabled={isSubmitting}
            />
          </div>

          <div>
            <label htmlFor="compute-identity-pool" className="mb-1 block text-sm text-fg-muted">
              Pool
            </label>
            <DialogSelect
              id="compute-identity-pool"
              value={resolvedPoolId}
              options={poolSelectOptions(pools)}
              onChange={setPoolId}
              disabled={isSubmitting}
            />
          </div>

          {creatingNewPool && (
            <div className="grid gap-3 sm:grid-cols-[1fr_11rem]">
              <div>
                <label htmlFor="compute-identity-new-pool-name" className="mb-1 block text-sm text-fg-muted">
                  Pool name
                </label>
                <input
                  id="compute-identity-new-pool-name"
                  type="text"
                  value={newPoolName}
                  onChange={(event) => setNewPoolName(event.target.value)}
                  placeholder="gpu"
                  maxLength={255}
                  className="w-full rounded border border-line bg-bg px-3 py-2 font-mono text-sm text-fg placeholder:text-fg-subtle outline-none transition-colors focus:border-athena-400"
                  autoCapitalize="off"
                  autoCorrect="off"
                  spellCheck={false}
                  disabled={isSubmitting}
                />
              </div>
              <div>
                <label htmlFor="compute-identity-new-pool-scope" className="mb-1 block text-sm text-fg-muted">
                  Scope
                </label>
                <DialogSelect
                  id="compute-identity-new-pool-scope"
                  value={newPoolScope}
                  options={POOL_SCOPE_OPTIONS}
                  onChange={(value) => setNewPoolScope(value as ComputePoolScope)}
                  disabled={isSubmitting}
                />
              </div>
            </div>
          )}

          <fieldset>
            <legend className="mb-1 block text-sm text-fg-muted">Endpoint capabilities</legend>
            <label className="flex items-center gap-2 text-sm text-fg">
              <input
                type="checkbox"
                checked={daemonEnabled}
                onChange={(event) => setDaemonEnabled(event.target.checked)}
                className="dialog-checkbox"
                disabled={isSubmitting}
              />
              Repository daemon (<span className="font-mono">athena sync</span>)
            </label>
          </fieldset>

          <fieldset>
            <legend className="mb-1 block text-sm text-fg-muted">Runner backends</legend>
            <div className="flex items-center gap-4">
              {BACKEND_OPTIONS.map((backend) => (
                <label key={backend} className="flex items-center gap-2 text-sm text-fg">
                  <input
                    type="checkbox"
                    checked={backends.includes(backend)}
                    onChange={() => toggleBackend(backend)}
                    className="dialog-checkbox"
                    disabled={isSubmitting}
                  />
                  {backend}
                </label>
              ))}
            </div>
          </fieldset>

          {!hasCapability && (
            <p className="text-xs text-warning">
              Enable the repository daemon or at least one runner backend.
            </p>
          )}

          {(createMutation.isError || createPoolMutation.isError) && (
            <p className="text-xs text-error">Failed to create compute identity. Try again.</p>
          )}
        </div>
      )}
    </StandardDialog>
  )
}
