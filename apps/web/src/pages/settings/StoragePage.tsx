import { formatBytes as formatSharedBytes } from '@athena/frontend/format'
import { HardDrive } from 'lucide-react'

import { useMyTeams } from '@/api/hooks'
import { useTeamStorageBreakdown, useTeamStorageSummary } from '@/api/hooks/usage'
import CenteredLoader from '@/components/ui/CenteredLoader'
import CollectionState from '@/components/ui/CollectionState'

const formatStorageBytes = (bytes: number) => formatSharedBytes(bytes, { decimals: 2 })

export default function StoragePage() {
  const teamsQuery = useMyTeams()
  const teams = teamsQuery.data
  const teamsUnavailable = Boolean(teamsQuery.error) && teams === undefined
  const teamsLoading = teams === undefined && !teamsUnavailable
  const activeTeam = teams?.find((team) => team.is_selected) ?? null
  const storageSummaryQuery = useTeamStorageSummary({
    enabled: teams !== undefined && !!activeTeam,
  })
  const storageBreakdownQuery = useTeamStorageBreakdown(
    true,
    { enabled: teams !== undefined && !!activeTeam },
  )
  const storageSummary = storageSummaryQuery.data
  const storageBreakdown = storageBreakdownQuery.data
  const storageLoading = storageSummaryQuery.isLoading && storageSummary === undefined
  const storageUnavailable = Boolean(storageSummaryQuery.error) && storageSummary === undefined

  if (teamsLoading) {
    return <CenteredLoader className="min-h-48" />
  }

  if (teamsUnavailable) {
    return (
      <CollectionState
        kind="error"
        title="Unable to load storage."
        onRetry={() => teamsQuery.refetch()}
      />
    )
  }

  if (!activeTeam) {
    return <CollectionState kind="empty" icon={HardDrive} title="No active team." />
  }

  const storageUsagePercent = storageSummary?.usage_percent ?? 0
  const storageToneClass = storageUsagePercent >= 95
    ? 'text-red-400'
    : storageUsagePercent >= 80
      ? 'text-yellow-400'
      : 'text-athena-400'
  const storageBarClass = storageUsagePercent >= 95
    ? 'bg-gradient-to-r from-red-600 to-red-400'
    : storageUsagePercent >= 80
      ? 'bg-gradient-to-r from-yellow-600 to-yellow-400'
      : 'bg-gradient-to-r from-athena-500 to-athena-400'

  return (
    <div className="space-y-6">
      <div className="rounded-lg border border-line p-6">
        <div className="mb-1 text-sm text-fg-muted">Athena-managed storage</div>

        {storageLoading ? (
          <CenteredLoader className="min-h-32" />
        ) : storageUnavailable ? (
          <CollectionState
            kind="error"
            title="Unable to load storage data."
            onRetry={() => storageSummaryQuery.refetch()}
          />
        ) : !storageSummary ? null : (
          <>
            <div className="flex items-baseline gap-2">
              <span className={`font-mono text-3xl font-semibold ${storageToneClass}`}>
                {formatStorageBytes(storageSummary.billable_storage_bytes)}
              </span>
              <span className="text-sm text-fg-muted">
                / {formatStorageBytes(storageSummary.limit_bytes)}
              </span>
            </div>

            <div className="mt-3 overflow-hidden rounded-full border border-white/[0.06] bg-white/[0.08]">
              <div
                className={`h-2.5 rounded-full transition-all duration-500 ${storageBarClass}`}
                style={{ width: `${Math.min(storageSummary.usage_percent, 100)}%` }}
              />
            </div>
            <div className="mt-1.5 text-right">
              <span className="text-xs text-fg-subtle">
                {storageSummary.usage_percent.toFixed(1)}% used
              </span>
            </div>

            <div className="mt-5 grid grid-cols-1 gap-4 sm:grid-cols-2">
              <div>
                <div className="mb-1 text-xs text-fg-subtle">Managed artifacts</div>
                <div className="font-mono text-sm text-fg">
                  {formatStorageBytes(storageSummary.managed_artifact_bytes)}
                </div>
              </div>
              <div>
                <div className="mb-1 text-xs text-fg-subtle">Code bundles</div>
                <div className="font-mono text-sm text-fg">
                  {formatStorageBytes(storageSummary.code_bundle_bytes)}
                </div>
              </div>
            </div>

          </>
        )}
      </div>

      {storageBreakdown?.labs && storageBreakdown.labs.length > 0 && (
        <div className="rounded-lg border border-line p-6">
          <h4 className="mb-3 font-medium text-fg-muted text-base">By Lab</h4>
          <div className="space-y-2">
            {[...storageBreakdown.labs]
              .sort(
                (left, right) =>
                  right.billable_storage_bytes - left.billable_storage_bytes,
              )
              .map((lab) => (
                <div
                  key={lab.lab_id}
                  className="flex items-center justify-between text-sm"
                >
                  <span className="min-w-0 flex-1 truncate text-xs text-fg">{lab.lab_name}</span>
                  <div className="ml-4 flex flex-shrink-0 items-center gap-4">
                    <span className="text-xs text-fg-subtle">
                      {lab.run_count} runs · {lab.event_count} events
                    </span>
                    <span className="text-fg">
                      {formatStorageBytes(lab.billable_storage_bytes)}
                    </span>
                  </div>
                </div>
              ))}
          </div>
        </div>
      )}
    </div>
  )
}
