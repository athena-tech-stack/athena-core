import ReadFailure from '@athena/frontend/ReadFailure'
import { useSearchParams, useNavigate } from 'react-router-dom'
import { useAuthStore } from '@/stores/auth'
import { useCurrentUser } from '@/api/hooks'
import { useEffect } from 'react'
import { LogOut } from 'lucide-react'
import {
  getSettingsComponent,
  isSettingsTab,
  useSettingsNav,
  type SettingsNavItem,
} from '@product/surfaces/settingsModel'
import { SettingsSupportAction } from '@product/surfaces/settings'

export default function SettingsPage() {
  const settingsNav = useSettingsNav()
  const [searchParams, setSearchParams] = useSearchParams()
  const navigate = useNavigate()
  const logout = useAuthStore((state) => state.logout)
  const userQuery = useCurrentUser()
  const { data: user } = userQuery
  const hasUserSnapshot = user !== undefined

  const rawTab = searchParams.get('tab')
  const rawSection = searchParams.get('section')
  const activeTab = isSettingsTab(rawTab, settingsNav) ? rawTab : 'profile'
  const ActiveComponent = getSettingsComponent(activeTab)

  useEffect(() => {
    if (rawTab === 'agents') {
      if (rawSection === 'mcp') {
        setSearchParams({ tab: 'mcp' }, { replace: true })
      } else if (rawSection === 'connections') {
        setSearchParams({ tab: 'developer', section: 'connections' }, { replace: true })
      } else {
        setSearchParams({ tab: 'developer' }, { replace: true })
      }
      return
    }
    if (rawTab === 'models') {
      if (rawSection === 'connections' || rawSection === 'api_keys') {
        setSearchParams({ tab: 'developer', section: rawSection }, { replace: true })
      } else {
        setSearchParams({ tab: 'developer' }, { replace: true })
      }
      return
    }
    if (rawTab === 'storage') {
      setSearchParams({ tab: 'usage', section: 'storage' }, { replace: true })
      return
    }
    if (rawTab && !isSettingsTab(rawTab, settingsNav)) {
      setSearchParams({ tab: 'profile' }, { replace: true })
    }
  }, [rawTab, rawSection, setSearchParams, settingsNav])

  const handleLogout = () => {
    logout()
    navigate('/login')
  }

  const accountNav = settingsNav.filter((item) => item.scope === 'account')
  const teamNav = settingsNav.filter((item) => item.scope === 'team')

  const renderNavItem = (item: SettingsNavItem) => {
    const Icon = item.icon
    const isActive = activeTab === item.id
    return (
      <button
        key={item.id}
        onClick={() => setSearchParams({ tab: item.id })}
        className={`w-full flex items-center gap-2.5 py-1.5 text-sm transition-colors ${
          isActive ? 'text-fg' : 'text-fg-muted hover:text-fg'
        }`}
      >
        <Icon className="w-4 h-4" />
        {item.label}
      </button>
    )
  }

  return (
    <div className="flex min-h-0 flex-1 items-start justify-center overflow-y-auto pt-[8vh]">
      <div className="flex w-full max-w-5xl px-8 pb-6">
        {/* Sidebar */}
        <aside className="w-48 flex-shrink-0 pr-12">
          {/* User header */}
          <div className="mb-6">
            {!hasUserSnapshot && userQuery.isError ? (
              <ReadFailure
                gap={1}
                message="Account unavailable"
                onRetry={() => userQuery.refetch()}
              />
            ) : !hasUserSnapshot ? (
              <div aria-hidden="true" className="h-9" />
            ) : (
              <>
                <div className="mb-0.5 min-w-0">
                  <span className="block truncate whitespace-nowrap text-sm font-medium text-fg">
                    {user.display_name || user.email?.split('@')[0] || 'User'}
                  </span>
                </div>
                <div className="text-xs text-fg-muted truncate">
                  {user.email}
                </div>
              </>
            )}
          </div>

          {/* Account navigation */}
          <nav aria-label="Account settings" className="space-y-0.5">
            {accountNav.map(renderNavItem)}
          </nav>

          {/* Team navigation */}
          <nav aria-label="Team settings" className="mt-4 pt-4 border-t border-line space-y-0.5">
            {teamNav.map(renderNavItem)}
          </nav>

          {/* Support */}
          <div className="mt-4 pt-4 border-t border-line space-y-0.5">
            <SettingsSupportAction />
            <button
              onClick={handleLogout}
              className="flex items-center gap-2.5 py-1.5 text-sm text-fg-muted hover:text-error transition-colors"
            >
              <LogOut className="w-4 h-4" />
              Sign out
            </button>
          </div>
        </aside>

        {/* Content area */}
        <main className="flex-1 min-w-0">
          <ActiveComponent />
        </main>
      </div>
    </div>
  )
}
