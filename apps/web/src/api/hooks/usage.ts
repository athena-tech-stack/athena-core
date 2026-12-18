import { useQuery } from '@tanstack/react-query'

import { api } from '../client'
import { usageKeys } from '../queryKeys'
import { useActiveTeamId } from './auth'

export interface UsageItem {
  date: string
  model: string
  input_tokens: number
  output_tokens: number
  cost_usd: number | null
  connection_scope: 'installation' | 'team'
  user_email?: string
  usage_details?: Record<string, unknown>
}

export interface TeamUsageResponse {
  total_cost_usd: number
  items: UsageItem[]
  by_member: Array<{ user_id: string; email: string; cost_usd: number | null; count: number }>
  by_model: Array<{ model: string; cost_usd: number | null; count: number }>
  by_lab: Array<{
    lab_id: string | null
    lab_name: string | null
    cost_usd: number | null
    count: number
  }>
}

export interface PersonalUsageResponse {
  total_cost_usd: number
  items: UsageItem[]
}

export interface TeamStorageSummaryResponse {
  billable_storage_bytes: number
  managed_artifact_bytes: number
  code_bundle_bytes: number
  limit_bytes: number
  usage_percent: number
}

export interface TeamStorageBreakdownEntry {
  lab_id: string
  lab_name: string
  billable_storage_bytes: number
  managed_artifact_bytes: number
  code_bundle_bytes: number
  run_count: number
  event_count: number
  artifact_count: number
  execution_output_count: number
}

export interface TeamStorageBreakdownResponse {
  labs: TeamStorageBreakdownEntry[]
}

export function useTeamUsage(days = 30, options?: { enabled?: boolean }) {
  const teamId = useActiveTeamId()
  return useQuery({
    queryKey: usageKeys.teamUsage(teamId, days),
    queryFn: () => api.get<TeamUsageResponse>(
      `/teams/${teamId}/usage`,
      { days },
    ),
    staleTime: 300_000,
    enabled: !!teamId && (options?.enabled ?? true),
  })
}

export function usePersonalUsage(days = 30, options?: { enabled?: boolean }) {
  const teamId = useActiveTeamId()
  return useQuery({
    queryKey: usageKeys.personalUsage(teamId, days),
    queryFn: () => api.get<PersonalUsageResponse>(
      `/teams/${teamId}/usage/me`,
      { days },
    ),
    staleTime: 300_000,
    enabled: !!teamId && (options?.enabled ?? true),
  })
}

export function useTeamStorageSummary(options?: { enabled?: boolean }) {
  const teamId = useActiveTeamId()
  return useQuery({
    queryKey: usageKeys.teamStorageSummary(teamId),
    queryFn: () => api.get<TeamStorageSummaryResponse>(
      `/teams/${teamId}/usage/storage`,
    ),
    staleTime: 300_000,
    enabled: !!teamId && (options?.enabled ?? true),
  })
}

export function useTeamStorageBreakdown(
  enabled = true,
  options?: { enabled?: boolean },
) {
  const teamId = useActiveTeamId()
  return useQuery({
    queryKey: usageKeys.teamStorageBreakdown(teamId),
    queryFn: () => api.get<TeamStorageBreakdownResponse>(
      `/teams/${teamId}/usage/storage/breakdown`,
    ),
    staleTime: 300_000,
    enabled: !!teamId && enabled && (options?.enabled ?? true),
  })
}
