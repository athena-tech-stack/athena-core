import type { ComponentType } from 'react'
import type { LucideIcon } from 'lucide-react'
import { BarChart3, Cable, Code2, User, Users } from 'lucide-react'

import ProfileSection from '@/components/settings/ProfileSection'
import McpConnections from '@/components/settings/McpConnections'
import AgentsSection from '@/components/settings/AgentsSection'
import UsagePage from '@/pages/settings/UsagePage'
import TeamPage from '@/pages/settings/TeamPage'

export type SettingsTabId = 'profile' | 'mcp' | 'team' | 'developer' | 'usage'
export type SettingsNavScope = 'account' | 'team'
export type SettingsNavItem = {
  id: SettingsTabId
  label: string
  icon: LucideIcon
  scope: SettingsNavScope
}

const CORE_SETTINGS_NAV: SettingsNavItem[] = [
  { id: 'profile', label: 'Profile', icon: User, scope: 'account' },
  { id: 'mcp', label: 'MCP', icon: Cable, scope: 'account' },
  { id: 'team', label: 'Team', icon: Users, scope: 'team' },
  { id: 'developer', label: 'Developer', icon: Code2, scope: 'team' },
  { id: 'usage', label: 'Usage', icon: BarChart3, scope: 'team' },
]

const CORE_SECTION_COMPONENTS: Partial<Record<SettingsTabId, ComponentType>> = {
  profile: ProfileSection,
  mcp: McpConnections,
  team: TeamPage,
  developer: AgentsSection,
  usage: UsagePage,
}

export function getSettingsNav(): SettingsNavItem[] {
  return CORE_SETTINGS_NAV
}

export function useSettingsNav(): SettingsNavItem[] {
  return CORE_SETTINGS_NAV
}

export function getSettingsComponent(tab: SettingsTabId): ComponentType {
  return CORE_SECTION_COMPONENTS[tab] || ProfileSection
}

export function isSettingsTab(
  value: string | null,
  settingsNav: SettingsNavItem[],
): value is SettingsTabId {
  return settingsNav.some((item) => item.id === value)
}
