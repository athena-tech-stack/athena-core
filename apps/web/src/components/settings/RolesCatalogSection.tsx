import { useId, useMemo, useState, type ReactNode } from 'react'
import { Eye, Pencil, Plus, Shield, Trash2 } from 'lucide-react'
import { PanelItemRow } from '@/components/ui/PanelItemRow'
import StandardDialog from '@/components/ui/StandardDialog'

export interface RoleActionItem {
  id: string
  group: string
  label: string
  is_read_only: boolean
}

export interface BuiltInRoleItem {
  role: string
  name: string
  description: string
  actions: string[]
}

export interface CustomRoleItem {
  id: string
  name: string
  description: string | null
  actions: string[]
  usage_count: number
}

export function RolesCatalogSection({
  scopeLabel,
  defaultBuiltInRoleKey,
  namePlaceholder,
  header,
  canManage,
  builtInRoles,
  customRoles,
  actionCatalog,
  busy,
  onCreateRole,
  onUpdateRole,
  onDeleteRole,
  createOpenTrigger,
}: {
  scopeLabel: 'lab' | 'team'
  defaultBuiltInRoleKey: string
  namePlaceholder: string
  header?: (openCreate: () => void) => ReactNode
  canManage: boolean
  builtInRoles: BuiltInRoleItem[]
  customRoles: CustomRoleItem[]
  actionCatalog: RoleActionItem[]
  busy: boolean
  onCreateRole: (body: { name: string; description: string | null; actions: string[] }) => Promise<unknown>
  onUpdateRole: (roleId: string, body: { name: string; description: string | null; actions: string[] }) => Promise<unknown>
  onDeleteRole: (roleId: string) => Promise<unknown>
  createOpenTrigger?: ReactNode
}) {
  const [dialog, setDialog] = useState<
    | { kind: 'create' }
    | { kind: 'view'; role: BuiltInRoleItem | CustomRoleItem }
    | { kind: 'edit' | 'delete'; role: CustomRoleItem }
    | null
  >(null)
  const formId = useId()
  const nameId = useId()
  const descriptionId = useId()
  const [name, setName] = useState('')
  const [description, setDescription] = useState('')
  const [selectedActions, setSelectedActions] = useState<Set<string>>(new Set())
  const [error, setError] = useState<string | null>(null)

  const groups = useMemo(() => {
    const grouped = new Map<string, RoleActionItem[]>()
    for (const item of actionCatalog) {
      const items = grouped.get(item.group)
      if (items) items.push(item)
      else grouped.set(item.group, [item])
    }
    return [...grouped]
  }, [actionCatalog])

  function openEditor(role?: CustomRoleItem) {
    const initial = role ?? builtInRoles.find((item) => item.role === defaultBuiltInRoleKey)
    setName(role?.name ?? '')
    setDescription(role?.description ?? '')
    setSelectedActions(new Set(initial?.actions ?? []))
    setError(null)
    setDialog(role ? { kind: 'edit', role } : { kind: 'create' })
  }

  function close() {
    if (!busy) setDialog(null)
  }

  async function save() {
    if (busy || !canManage || !dialog || dialog.kind === 'view') return
    setError(null)
    try {
      if (dialog.kind === 'delete') {
        await onDeleteRole(dialog.role.id)
      } else {
        const body = {
          name: name.trim(),
          description: description.trim() || null,
          actions: [...selectedActions],
        }
        if (!body.name || !body.actions.length) return
        if (dialog.kind === 'create') await onCreateRole(body)
        else await onUpdateRole(dialog.role.id, body)
      }
      setDialog(null)
    } catch (err) {
      setError((err as Error).message || `Could not update ${scopeLabel} role.`)
    }
  }

  return (
    <div className="space-y-4">
      {header ? header(() => openEditor()) : (
        <div className="flex items-center justify-between gap-3">
          <h3 className="text-lg font-medium text-fg-muted">Roles</h3>
          {canManage ? (
            createOpenTrigger ?? (
              <button type="button" className="btn-primary btn-sm" onClick={() => openEditor()}>
                <Plus className="h-3.5 w-3.5" />
                Create role
              </button>
            )
          ) : null}
        </div>
      )}

      <div className="space-y-2">
        {[...builtInRoles, ...customRoles].map((role) => {
          const custom = 'id' in role
          const kind = custom ? 'Custom' : 'Built-in'
          const handleOpen = () => {
            if (custom && canManage) openEditor(role)
            else setDialog({ kind: 'view', role })
          }
          return (
            <PanelItemRow
              key={custom ? role.id : role.role}
              icon={<Shield className="h-4 w-4 text-fg-muted" />}
              title={role.name}
              metadata={`${kind} · ${role.actions.length} permissions${custom ? ` · ${role.usage_count} uses` : ''}`}
              selectAriaLabel={`Open ${role.name} ${scopeLabel} role`}
              onSelect={handleOpen}
              actions={custom && canManage ? (
                <>
                  <button
                    type="button"
                    className="btn-ghost btn-icon btn-sm text-fg-muted hover:text-fg"
                    aria-label={`Edit ${role.name} role`}
                    title="Edit role"
                    onClick={handleOpen}
                  >
                    <Pencil className="h-4 w-4" />
                  </button>
                  <button
                    type="button"
                    className="btn-ghost btn-icon btn-sm text-error hover:bg-error/10"
                    aria-label={`Delete ${role.name} role`}
                    title="Delete role"
                    onClick={() => {
                      setError(null)
                      setDialog({ kind: 'delete', role })
                    }}
                  >
                    <Trash2 className="h-4 w-4" />
                  </button>
                </>
              ) : (
                <button
                  type="button"
                  className="btn-ghost btn-icon btn-sm text-fg-muted hover:text-fg"
                  aria-label={`View ${role.name} permissions`}
                  title="View permissions"
                  onClick={handleOpen}
                >
                  <Eye className="h-4 w-4" />
                </button>
              )}
            />
          )
        })}
      </div>

      {dialog?.kind === 'view' ? (() => {
        const granted = new Set(dialog.role.actions)
        const isBuiltIn = !('id' in dialog.role)
        return (
          <StandardDialog
            title={dialog.role.name}
            description={
              dialog.role.description
              || (isBuiltIn
                ? `Built-in ${scopeLabel} role (read-only).`
                : `Custom ${scopeLabel} role permissions (read-only).`)
            }
            icon={<Shield className="h-4 w-4" />}
            size="wide"
            onClose={close}
            footer={(
              <button type="button" className="btn-secondary btn-sm" onClick={close}>
                Close
              </button>
            )}
          >
            <div className="grid gap-4 md:grid-cols-2 lg:grid-cols-3">
              {groups.map(([group, items]) => (
                <fieldset key={group} className="rounded-lg border border-line p-4 space-y-2">
                  <legend className="px-1 text-xs font-medium uppercase tracking-wider text-fg-muted">
                    {group}
                  </legend>
                  {items.map((item) => {
                    const allowed = granted.has(item.id)
                    return (
                      <div
                        key={item.id}
                        className={`flex items-start gap-2.5 text-sm ${allowed ? 'text-fg-muted' : 'opacity-45'}`}
                        title={item.id}
                      >
                        <input
                          type="checkbox"
                          className="mt-0.5 accent-athena-500"
                          checked={allowed}
                          readOnly
                          disabled
                          tabIndex={-1}
                        />
                        <span className="min-w-0">
                          <span className="block leading-snug text-fg">{item.label}</span>
                          <span className="block font-mono text-[11px] text-fg-subtle">{item.id}</span>
                        </span>
                      </div>
                    )
                  })}
                </fieldset>
              ))}
            </div>
          </StandardDialog>
        )
      })() : null}

      {dialog?.kind === 'create' || dialog?.kind === 'edit' ? (
        <StandardDialog
          title={dialog.kind === 'create' ? `Create ${scopeLabel} role` : `Edit ${scopeLabel} role`}
          description={`Select the ${scopeLabel} permissions granted by this custom role.`}
          icon={<Shield className="h-4 w-4" />}
          size="wide"
          onClose={close}
          footer={(
            <>
              <button type="button" className="btn-secondary btn-sm" disabled={busy} onClick={close}>
                Cancel
              </button>
              <button
                type="submit"
                form={formId}
                className="btn-primary btn-sm"
                disabled={busy || !name.trim() || !selectedActions.size}
              >
                {busy ? 'Saving…' : 'Save role'}
              </button>
            </>
          )}
        >
          <form
            id={formId}
            className="space-y-5"
            onSubmit={(event) => {
              event.preventDefault()
              void save()
            }}
          >
            <div className="grid gap-4 sm:grid-cols-2">
              <div>
                <label htmlFor={nameId} className="mb-1 block text-sm text-fg-muted">Name</label>
                <input
                  id={nameId}
                  type="text"
                  placeholder={namePlaceholder}
                  className="input rounded"
                  value={name}
                  onChange={(event) => setName(event.target.value)}
                />
              </div>
              <div>
                <label htmlFor={descriptionId} className="mb-1 block text-sm text-fg-muted">Description</label>
                <input
                  id={descriptionId}
                  type="text"
                  placeholder="Optional description"
                  className="input rounded"
                  value={description}
                  onChange={(event) => setDescription(event.target.value)}
                />
              </div>
            </div>

            <div className="grid gap-4 md:grid-cols-2 lg:grid-cols-3">
              {groups.map(([group, items]) => (
                <fieldset key={group} className="rounded-lg border border-line p-4 space-y-2">
                  <legend className="px-1 text-xs font-medium uppercase tracking-wider text-fg-muted">
                    {group}
                  </legend>
                  {items.map((item) => (
                    <label
                      key={item.id}
                      className="flex items-start gap-2.5 text-sm text-fg-muted cursor-pointer"
                      title={item.id}
                    >
                      <input
                        type="checkbox"
                        className="mt-0.5 accent-athena-500"
                        checked={selectedActions.has(item.id)}
                        onChange={(event) => {
                          const checked = event.target.checked
                          setSelectedActions((current) => {
                            const next = new Set(current)
                            if (checked) next.add(item.id)
                            else next.delete(item.id)
                            return next
                          })
                        }}
                      />
                      <span className="min-w-0">
                        <span className="block leading-snug text-fg">{item.label}</span>
                        <span className="block font-mono text-[11px] text-fg-subtle">{item.id}</span>
                      </span>
                    </label>
                  ))}
                </fieldset>
              ))}
            </div>
            {error ? <p role="alert" className="text-xs text-error">{error}</p> : null}
          </form>
        </StandardDialog>
      ) : null}

      {dialog?.kind === 'delete' ? (
        <StandardDialog
          role="alertdialog"
          title={`Delete ${scopeLabel} role`}
          tone="danger"
          icon={<Trash2 className="h-4 w-4" />}
          onClose={close}
          footer={(
            <>
              <button type="button" className="btn-secondary btn-sm" disabled={busy} onClick={close}>
                Cancel
              </button>
              <button type="button" className="btn-danger btn-sm" disabled={busy} onClick={save}>
                Delete role
              </button>
            </>
          )}
        >
          <p className="text-sm text-fg-muted">Delete {dialog.role.name} from this {scopeLabel}?</p>
          {error ? <p role="alert" className="mt-2 text-xs text-error">{error}</p> : null}
        </StandardDialog>
      ) : null}
    </div>
  )
}
