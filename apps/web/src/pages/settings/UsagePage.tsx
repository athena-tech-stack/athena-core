import { formatCurrency as formatSharedCurrency, formatTokens } from '@athena/frontend/format'
import { useLocalTabs } from '@athena/frontend/useLocalTabs'
import { useEffect, useState } from 'react'
import { useInRouterContext, useSearchParams } from 'react-router-dom'
import {
  BarChart3,
  ChevronLeft,
  ChevronRight,
} from 'lucide-react'

import { useMyTeams } from '@/api/hooks'
import {
  usePersonalUsage,
  useTeamUsage,
} from '@/api/hooks/usage'
import CenteredLoader from '@/components/ui/CenteredLoader'
import CollectionState from '@/components/ui/CollectionState'
import {
  SettingsCreditsSection,
  SettingsStorageSection,
} from '@product/surfaces/settings'

type UsageSectionTab = 'inference' | 'storage'

const PAGE_SIZE = 20

const formatCurrency = (usd: number | null) => formatSharedCurrency(usd, { decimals: 4 })

function formatInputTokens(inputTokens: number, details?: Record<string, unknown>) {
  if (!details) return formatTokens(inputTokens)
  const cacheRead = Number(details.cache_read_input_tokens ?? 0)
  const cacheCreation = Number(details.cache_creation_input_tokens ?? 0)
  const cached = cacheRead + cacheCreation
  if (cached > 0) {
    return `${formatTokens(inputTokens)} (${formatTokens(cached)} cached)`
  }
  return formatTokens(inputTokens)
}

const PERIOD_OPTIONS = [
  { label: '7 days', value: 7 },
  { label: '30 days', value: 30 },
  { label: '90 days', value: 90 },
] as const

function InferenceUsagePanel() {
  const [days, setDays] = useState(30)
  const [itemPage, setItemPage] = useState(0)

  const teamsQuery = useMyTeams()
  const teams = teamsQuery.data
  const teamsUnavailable = Boolean(teamsQuery.error) && teams === undefined
  const teamsLoading = teams === undefined && !teamsUnavailable
  const activeTeam = teams?.find((team) => team.is_selected) ?? null
  const canViewTeamUsage = activeTeam?.capabilities.can_view_team_usage ?? false

  const teamUsageQuery = useTeamUsage(days, {
    enabled: teams !== undefined && canViewTeamUsage,
  })
  const personalUsageQuery = usePersonalUsage(days, {
    enabled: teams !== undefined && !canViewTeamUsage,
  })

  const teamUsage = teamUsageQuery.data
  const personalUsage = personalUsageQuery.data
  const usageQuery = canViewTeamUsage ? teamUsageQuery : personalUsageQuery
  const usage = canViewTeamUsage ? teamUsage : personalUsage
  const usageLoading = usageQuery.isLoading && usage === undefined
  const usageUnavailable = Boolean(usageQuery.error) && usage === undefined

  useEffect(() => {
    setItemPage(0)
  }, [days, usage])

  if (teamsLoading) {
    return <CenteredLoader className="min-h-48" />
  }

  if (teamsUnavailable) {
    return (
      <CollectionState
        kind="error"
        title="Unable to load usage."
        onRetry={() => teamsQuery.refetch()}
      />
    )
  }

  return (
    <div className="space-y-6">
      <SettingsCreditsSection />

      <div className="flex items-center justify-between gap-3">
        {!canViewTeamUsage && activeTeam?.name ? (
          <div className="text-xs text-fg-subtle">
            Attributed to <span className="text-fg-muted">{activeTeam.name}</span>
          </div>
        ) : (
          <div />
        )}
        <div className="flex items-center gap-1">
          {PERIOD_OPTIONS.map((opt) => (
            <button
              key={opt.value}
              onClick={() => setDays(opt.value)}
              className={`rounded px-2.5 py-1 text-xs transition-colors ${
                days === opt.value
                  ? 'bg-athena-500/20 text-athena-400'
                  : 'text-fg-muted hover:text-fg'
              }`}
            >
              {opt.label}
            </button>
          ))}
        </div>
      </div>

      {usageLoading ? (
        <CenteredLoader className="min-h-40" />
      ) : usageUnavailable ? (
        <CollectionState
          kind="error"
          title="Unable to load usage data."
          onRetry={() => usageQuery.refetch()}
        />
      ) : !usage ? null : (
        <>
          <div className="rounded-lg border border-line p-6">
            <div className="mb-1 text-sm text-fg-muted">Total Cost ({days} days)</div>
            <div className="font-mono text-2xl font-semibold text-athena-400">
              ${usage.total_cost_usd.toFixed(2)}
            </div>
          </div>

          {canViewTeamUsage && teamUsage?.by_model && teamUsage.by_model.length > 0 && (
            <div className="rounded-lg border border-line p-6">
              <h4 className="mb-3 font-medium text-fg-muted text-base">By Model</h4>
              <div className="space-y-2">
                {teamUsage.by_model.map((model) => (
                  <div
                    key={model.model}
                    className="flex items-center justify-between text-sm"
                  >
                    <span className="font-mono text-xs text-fg">{model.model}</span>
                    <div className="flex items-center gap-4">
                      <span className="text-xs text-fg-subtle">{model.count} calls</span>
                      <span className="text-fg">{formatCurrency(model.cost_usd)}</span>
                    </div>
                  </div>
                ))}
              </div>
            </div>
          )}

          {canViewTeamUsage && teamUsage?.by_lab && teamUsage.by_lab.length > 0 && (
            <div className="rounded-lg border border-line p-6">
              <h4 className="mb-3 font-medium text-fg-muted text-base">By Lab</h4>
              <div className="space-y-2">
                {teamUsage.by_lab.map((lab) => (
                  <div
                    key={lab.lab_id ?? 'unattributed'}
                    className="flex items-center justify-between text-sm"
                  >
                    <span className="text-xs text-fg">{lab.lab_name ?? 'Unattributed'}</span>
                    <div className="flex items-center gap-4">
                      <span className="text-xs text-fg-subtle">{lab.count} calls</span>
                      <span className="text-fg">{formatCurrency(lab.cost_usd)}</span>
                    </div>
                  </div>
                ))}
              </div>
            </div>
          )}

          {canViewTeamUsage && teamUsage?.by_member && teamUsage.by_member.length > 0 && (
            <div className="rounded-lg border border-line p-6">
              <h4 className="mb-3 font-medium text-fg-muted text-base">By Member</h4>
              <div className="space-y-2">
                {teamUsage.by_member.map((member) => (
                  <div
                    key={member.user_id}
                    className="flex items-center justify-between text-sm"
                  >
                    <span className="text-xs text-fg">{member.email}</span>
                    <div className="flex items-center gap-4">
                      <span className="text-xs text-fg-subtle">{member.count} calls</span>
                      <span className="text-fg">{formatCurrency(member.cost_usd)}</span>
                    </div>
                  </div>
                ))}
              </div>
            </div>
          )}

          {usage.items.length > 0 ? (() => {
            const totalPages = Math.ceil(usage.items.length / PAGE_SIZE)
            const start = itemPage * PAGE_SIZE
            const pageItems = usage.items.slice(start, start + PAGE_SIZE)

            return (
              <div className="overflow-hidden rounded-lg border border-line">
                <table className="w-full text-sm">
                  <thead>
                    <tr className="border-b border-line text-left text-fg-muted">
                      <th className="px-4 py-2.5 font-medium">Date</th>
                      <th className="px-4 py-2.5 font-medium">Model</th>
                      <th className="px-4 py-2.5 text-right font-medium">Tokens</th>
                      <th className="px-4 py-2.5 text-right font-medium">Cost</th>
                      <th className="px-4 py-2.5 text-right font-medium">Connection</th>
                    </tr>
                  </thead>
                  <tbody>
                    {pageItems.map((item, index) => (
                      <tr
                        key={index}
                        className="border-b border-line last:border-0 hover:bg-white/[0.02]"
                      >
                        <td className="px-4 py-2 text-xs text-fg-muted">
                          {new Date(item.date).toLocaleDateString()}
                        </td>
                        <td className="px-4 py-2 font-mono text-xs text-fg">{item.model}</td>
                        <td className="px-4 py-2 text-right text-xs text-fg-muted">
                          {formatInputTokens(item.input_tokens, item.usage_details)} in / {formatTokens(item.output_tokens)} out
                        </td>
                        <td className="px-4 py-2 text-right text-xs text-fg">
                          {formatCurrency(item.cost_usd)}
                        </td>
                        <td className="px-4 py-2 text-right text-xs capitalize text-fg-subtle">
                          {item.connection_scope}
                        </td>
                      </tr>
                    ))}
                  </tbody>
                </table>
                {totalPages > 1 && (
                  <div className="flex items-center justify-between border-t border-line px-4 py-2.5">
                    <span className="text-xs text-fg-muted">
                      Showing {start + 1}-{Math.min(start + PAGE_SIZE, usage.items.length)} of{' '}
                      {usage.items.length}
                      {usage.items.length >= 500 ? ' (latest)' : ''}
                    </span>
                    <div className="flex items-center gap-1">
                      <button
                        onClick={() => setItemPage((page) => Math.max(0, page - 1))}
                        disabled={itemPage === 0}
                        className="rounded p-1 text-fg-muted hover:bg-white/5 disabled:cursor-not-allowed disabled:opacity-30"
                      >
                        <ChevronLeft className="h-4 w-4" />
                      </button>
                      <button
                        onClick={() => setItemPage((page) => Math.min(totalPages - 1, page + 1))}
                        disabled={itemPage >= totalPages - 1}
                        className="rounded p-1 text-fg-muted hover:bg-white/5 disabled:cursor-not-allowed disabled:opacity-30"
                      >
                        <ChevronRight className="h-4 w-4" />
                      </button>
                    </div>
                  </div>
                )}
              </div>
            )
          })() : (
            <div className="py-8 text-center text-sm text-fg-subtle">
              No usage recorded in the last {days} days.
            </div>
          )}
        </>
      )}
    </div>
  )
}

function UsageTabsView({
  activeTab,
  setActiveTab,
}: {
  activeTab: UsageSectionTab
  setActiveTab: (tab: UsageSectionTab) => void
}) {
  const tabs = useLocalTabs(activeTab, setActiveTab)
  const availableTabs: UsageSectionTab[] = ['inference', 'storage']

  return (
    <div className="space-y-5">
      <div>
        <h2 className="flex items-center gap-2 font-medium text-fg-muted text-xl">
          <BarChart3 className="h-4 w-4" />
          Usage
        </h2>
        <p className="mt-1 text-xs text-fg-subtle">
          Track inference activity and Athena-managed storage consumption.
        </p>
      </div>

      <div className="border-b border-line" {...tabs.listProps} aria-label="Usage sections">
        {availableTabs.map((tab) => (
          <button
            key={tab}
            {...tabs.tabProps(tab)}
            className={`mr-6 border-b-2 px-0.5 pb-2 text-sm transition-colors ${
              activeTab === tab
                ? 'border-athena-400 text-fg'
                : 'border-transparent text-fg-muted hover:text-fg'
            }`}
          >
            {tab === 'inference' ? 'Inference' : 'Storage'}
          </button>
        ))}
      </div>

      <div {...tabs.panelProps(activeTab)}>
        {activeTab === 'inference' ? (
          <InferenceUsagePanel />
        ) : (
          <SettingsStorageSection />
        )}
      </div>
    </div>
  )
}

function RouterUsagePage() {
  const [searchParams, setSearchParams] = useSearchParams()
  const section = searchParams.get('section')
  const activeTab: UsageSectionTab = section === 'storage' ? 'storage' : 'inference'
  const setActiveTab = (tab: UsageSectionTab) => {
    const next = new URLSearchParams(searchParams)
    next.set('section', tab)
    setSearchParams(next)
  }
  return <UsageTabsView activeTab={activeTab} setActiveTab={setActiveTab} />
}

function LocalUsagePage() {
  const [activeTab, setActiveTab] = useState<UsageSectionTab>('inference')
  return <UsageTabsView activeTab={activeTab} setActiveTab={setActiveTab} />
}

export default function UsagePage() {
  return useInRouterContext() ? <RouterUsagePage /> : <LocalUsagePage />
}
