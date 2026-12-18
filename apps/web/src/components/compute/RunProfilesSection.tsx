import { useMemo, useState } from 'react'
import { FileCode2, Plus, Trash2 } from 'lucide-react'

import {
  useCreateRunProfileFromRun,
  useDeleteRunProfile,
  useRunProfile,
  useRunProfiles,
} from '@/api/hooks/compute'
import { useRuns } from '@/api/hooks'
import CenteredLoader from '@/components/ui/CenteredLoader'
import CollectionState from '@/components/ui/CollectionState'
import DialogSelect from '@/components/ui/DialogSelect'
import StandardDialog from '@/components/ui/StandardDialog'
import { PanelItemRow } from '@/components/ui/PanelItemRow'
import { PanelSectionHeader } from '@/components/ui/PanelSection'
import { formatRunTitle } from '@/utils/runTitle'

const PROFILE_DATE_FORMATTER = new Intl.DateTimeFormat('en-US', {
  month: 'short',
  day: 'numeric',
  year: 'numeric',
  timeZone: 'UTC',
})

function ProfileYamlDialog({
  labId,
  profileId,
  open,
  onClose,
}: {
  labId: string
  profileId: string | null
  open: boolean
  onClose: () => void
}) {
  const profileQuery = useRunProfile(labId, profileId)
  const { data, isLoading, isError } = profileQuery
  const hasSnapshot = data !== undefined
  return (
    <StandardDialog
      open={open}
      title={data ? data.name : 'Run profile'}
      size="xl"
      icon={<FileCode2 className="h-4 w-4" />}
      onClose={onClose}
      footer={
        <button
          type="button"
          className="btn-secondary btn-sm"
          onClick={onClose}
        >
          Done
        </button>
      }
    >
      {isLoading && !hasSnapshot ? (
        <CenteredLoader className="min-h-40" label="Loading run profile" />
      ) : isError && !hasSnapshot ? (
        <CollectionState
          kind="error"
          title="Unable to load run profile."
          onRetry={() => profileQuery.refetch()}
        />
      ) : (
        <pre className="max-h-[60vh] overflow-auto rounded-lg border border-line bg-bg-secondary p-4 text-xs text-fg whitespace-pre">
          {data?.read_only_yaml ?? ''}
        </pre>
      )}
    </StandardDialog>
  )
}

function CreateProfileDialog({
  labId,
  open,
  onClose,
}: {
  labId: string
  open: boolean
  onClose: () => void
}) {
  const runsQuery = useRuns(labId, {
    scope: 'all',
    pageSize: 100,
    enabled: open,
  })
  const { data, isLoading, isError } = runsQuery
  const hasRunSnapshot = data !== undefined
  const create = useCreateRunProfileFromRun(labId)
  const runs = useMemo(
    () => data?.pages.flatMap((page) => page.runs) ?? [],
    [data],
  )
  const [runId, setRunId] = useState<string | null>(null)
  const [name, setName] = useState('')
  const hasRuns = runs.length > 0
  const options = hasRuns
    ? runs.map((run) => ({
        value: run.id,
        label: formatRunTitle(run.run_number, run.name),
      }))
    : [{ value: '__no_runs__', label: 'No runs' }]
  const selectedRunId = hasRuns ? (runId ?? options[0]?.value ?? null) : null
  const submit = () => {
    if (!selectedRunId || !name.trim()) return
    create.mutate(
      { run_id: selectedRunId, name: name.trim() },
      { onSuccess: onClose },
    )
  }
  return (
    <StandardDialog
      open={open}
      title="Create profile"
      size="xl"
      icon={<Plus className="h-4 w-4" />}
      onClose={onClose}
      footer={
        <>
          <button type="button" className="btn-ghost btn-sm" onClick={onClose}>
            Cancel
          </button>
          <button
            type="button"
            className="btn-primary btn-sm"
            disabled={!selectedRunId || !name.trim() || create.isPending}
            onClick={submit}
          >
            {create.isPending ? 'Creating…' : 'Create profile'}
          </button>
        </>
      }
    >
      <div className="space-y-5">
        <div>
          <label
            htmlFor="run-profile-name"
            className="mb-1 block text-sm text-fg-muted"
          >
            Name
          </label>
          <input
            id="run-profile-name"
            type="text"
            value={name}
            onChange={(event) => setName(event.target.value)}
            placeholder="gpu-defaults"
            className="w-full rounded border border-line bg-bg px-3 py-2 font-mono text-sm text-fg placeholder:text-fg-subtle outline-none transition-colors focus:border-athena-400"
            autoCapitalize="off"
            autoCorrect="off"
            spellCheck={false}
            disabled={create.isPending}
          />
        </div>
        <div>
          <label
            htmlFor="run-profile-source-run"
            className="mb-1 block text-sm text-fg-muted"
          >
            Run
          </label>
          {isLoading && !hasRunSnapshot ? (
            <CenteredLoader className="min-h-10" label="Loading runs" size="sm" />
          ) : isError && !hasRunSnapshot ? (
            <CollectionState
              kind="error"
              title="Unable to load runs."
              onRetry={() => runsQuery.refetch()}
              className="p-4"
            />
          ) : (
            <DialogSelect
              id="run-profile-source-run"
              value={selectedRunId ?? '__no_runs__'}
              options={options}
              onChange={setRunId}
              disabled={!hasRuns || create.isPending}
            />
          )}
        </div>
        {create.isError ? (
          <p className="text-xs text-error">Could not create the profile.</p>
        ) : null}
      </div>
    </StandardDialog>
  )
}

function DeleteProfileDialog({
  labId,
  profileId,
  name,
  open,
  onClose,
}: {
  labId: string
  profileId: string | null
  name: string | null
  open: boolean
  onClose: () => void
}) {
  const remove = useDeleteRunProfile(labId)
  const submit = () => {
    if (!profileId) return
    remove.mutate(profileId, { onSuccess: onClose })
  }
  return (
    <StandardDialog
      open={open}
      title="Delete run profile?"
      description="Unavailable for future launches; existing runs are unchanged."
      tone="danger"
      size="lg"
      icon={<Trash2 className="h-4 w-4" />}
      onClose={onClose}
      footer={
        <>
          <button type="button" className="btn-ghost btn-sm" onClick={onClose}>
            Cancel
          </button>
          <button
            type="button"
            className="btn-danger btn-sm"
            onClick={submit}
            disabled={remove.isPending}
          >
            {remove.isPending ? 'Deleting…' : 'Delete'}
          </button>
        </>
      }
    >
      <p className="truncate text-sm font-medium text-fg" title={name ?? undefined}>
        {name}
      </p>
    </StandardDialog>
  )
}

export function RunProfilesSection({ labId }: { labId: string }) {
  const profilesQuery = useRunProfiles(labId)
  const { data, isLoading, isError } = profilesQuery
  const profiles = data?.profiles ?? []
  const hasProfileSnapshot = data !== undefined
  const [yamlProfileId, setYamlProfileId] = useState<string | null>(null)
  const [showYaml, setShowYaml] = useState(false)
  const [showCreate, setShowCreate] = useState(false)
  const [deleteTarget, setDeleteTarget] = useState<{
    id: string
    name: string
  } | null>(null)

  return (
    <div className="space-y-6">
      <PanelSectionHeader
        title="Run profiles"
        description="Run profiles apply reusable configuration and execution policy when a run starts."
        icon={<FileCode2 className="h-5 w-5" />}
        action={(
          <button
            type="button"
            className="btn-primary btn-sm shrink-0 whitespace-nowrap"
            onClick={() => setShowCreate(true)}
          >
            <Plus className="h-3.5 w-3.5" />
            Create profile
          </button>
        )}
      />

      {isLoading && !hasProfileSnapshot ? (
        <CenteredLoader className="min-h-32" label="Loading run profiles" />
      ) : isError && !hasProfileSnapshot ? (
        <CollectionState
          kind="error"
          title="Unable to load run profiles."
          onRetry={() => profilesQuery.refetch()}
        />
      ) : profiles.length === 0 ? (
        <CollectionState
          kind="empty"
          icon={FileCode2}
          title="No run profiles configured."
          description="Create a profile from a run or add one with the CLI."
        />
      ) : (
        <div className="space-y-2">
          {profiles.map((profile) => (
            <PanelItemRow
              key={profile.id}
              icon={<FileCode2 className="h-4 w-4 text-fg-muted" />}
              title={profile.name}
              metadata={(
                <time dateTime={profile.created_at} className="font-mono">
                  Created {PROFILE_DATE_FORMATTER.format(new Date(profile.created_at))}
                </time>
              )}
              actions={
                <>
                  <button
                    type="button"
                    className="btn-ghost btn-sm h-8 leading-none"
                    onClick={() => {
                      setYamlProfileId(profile.id)
                      setShowYaml(true)
                    }}
                  >
                    View YAML
                  </button>
                  <button
                    type="button"
                    className="btn-ghost btn-icon btn-sm text-error"
                    aria-label={`Delete ${profile.name}`}
                    onClick={() => setDeleteTarget(profile)}
                  >
                    <Trash2 className="h-4 w-4" />
                  </button>
                </>
              }
            />
          ))}
        </div>
      )}

      <ProfileYamlDialog
        labId={labId}
        profileId={yamlProfileId}
        open={showYaml}
        onClose={() => setShowYaml(false)}
      />
      <CreateProfileDialog
        labId={labId}
        open={showCreate}
        onClose={() => setShowCreate(false)}
      />
      <DeleteProfileDialog
        labId={labId}
        profileId={deleteTarget?.id ?? null}
        name={deleteTarget?.name ?? null}
        open={deleteTarget !== null}
        onClose={() => setDeleteTarget(null)}
      />
    </div>
  )
}
