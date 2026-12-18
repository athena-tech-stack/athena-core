import RetryButton from '@athena/frontend/RetryButton'
import { useEffect, useRef, useState } from 'react'
import { Link, useLocation, useMatch, useNavigate } from 'react-router-dom'
import { FlaskConical, LogOut } from 'lucide-react'

import { useCurrentUser, useLab, useMyTeams } from '@/api/hooks'
import { getAppLogoHref } from '@/constants/features'
import { useAuthStore } from '@/stores/auth'

function getInitial(displayName?: string | null, email?: string | null): string {
  return displayName?.[0]?.toUpperCase() || email?.[0]?.toUpperCase() || '?'
}

function breadcrumbSegmentClass(
  visible: boolean,
  collapseDelay: string,
  expandDelay = 'delay-0',
): string {
  return [
    'flex min-w-0 items-center gap-2 overflow-hidden whitespace-nowrap transition-[max-width,opacity,transform,margin-left] duration-300 ease-out',
    visible
      ? `ml-2 max-w-[16rem] translate-x-0 opacity-100 ${expandDelay}`
      : `ml-0 max-w-0 -translate-x-1 opacity-0 ${collapseDelay}`,
  ].join(' ')
}

interface BreadcrumbLab {
  id: string
  name: string
}

export default function AppShellHeader() {
  const navigate = useNavigate()
  const location = useLocation()
  const nestedLabMatch = useMatch('/app/labs/:labId/*')
  const rootLabMatch = useMatch('/app/labs/:labId')
  const labMatch = nestedLabMatch ?? rootLabMatch
  const labId = labMatch?.params.labId
  const isLabDetailRoute = !!labId
  const activeSettingsTab = new URLSearchParams(location.search).get('tab') ?? 'profile'
  const isTeamSettings = location.pathname === '/app/settings' && activeSettingsTab === 'team'
  const logout = useAuthStore((state) => state.logout)
  const userQuery = useCurrentUser()
  const { data: user } = userQuery
  const teamsQuery = useMyTeams()
  const { data: teams, isLoading: teamsLoading } = teamsQuery
  const { data: lab } = useLab(labId ?? '')
  const hasUserSnapshot = user !== undefined
  const hasTeamsSnapshot = teams !== undefined
  const teamReadFailed = teamsQuery.isError && !hasTeamsSnapshot

  const activeTeam = teams?.find((team) => team.id === user?.selected_team_id)
    ?? teams?.find((team) => team.is_selected)
    ?? null
  const labBreadcrumbId = lab?.id ?? null
  const labBreadcrumbName = lab?.name ?? null
  const [expanded, setExpanded] = useState(false)
  const [displayLab, setDisplayLab] = useState<BreadcrumbLab | null>(null)
  const collapseTimerRef = useRef<number | null>(null)
  const labUnmountTimerRef = useRef<number | null>(null)
  const showFullBreadcrumb = expanded
  const showLabBreadcrumb = showFullBreadcrumb && isLabDetailRoute && !!displayLab

  const clearCollapseTimer = () => {
    if (collapseTimerRef.current !== null) {
      window.clearTimeout(collapseTimerRef.current)
      collapseTimerRef.current = null
    }
  }

  const clearLabUnmountTimer = () => {
    if (labUnmountTimerRef.current !== null) {
      window.clearTimeout(labUnmountTimerRef.current)
      labUnmountTimerRef.current = null
    }
  }

  const scheduleCollapse = () => {
    if (!isLabDetailRoute) return
    clearCollapseTimer()
    collapseTimerRef.current = window.setTimeout(() => {
      setExpanded(false)
      collapseTimerRef.current = null
    }, 120)
  }

  const expandChrome = () => {
    if (!isLabDetailRoute) return
    clearCollapseTimer()
    setExpanded(true)
  }

  useEffect(() => {
    clearCollapseTimer()
    if (isLabDetailRoute || teamsLoading) {
      setExpanded(false)
    } else {
      setExpanded(true)
    }
    return clearCollapseTimer
  }, [isLabDetailRoute, location.pathname, teamsLoading])

  useEffect(() => {
    clearLabUnmountTimer()

    if (labBreadcrumbId && labBreadcrumbName !== null) {
      setDisplayLab({ id: labBreadcrumbId, name: labBreadcrumbName })
    } else if (!isLabDetailRoute) {
      labUnmountTimerRef.current = window.setTimeout(() => {
        setDisplayLab(null)
        labUnmountTimerRef.current = null
      }, 360)
    }

    return clearLabUnmountTimer
  }, [isLabDetailRoute, labBreadcrumbId, labBreadcrumbName])

  const handleLogout = () => {
    logout()
    navigate('/login')
  }

  return (
    <div className="pointer-events-none absolute inset-x-0 top-0 z-40 hidden h-12 items-center justify-between px-4 lg:flex">
      <nav
        className="pointer-events-auto flex min-w-0 items-center gap-0 rounded-lg border border-transparent bg-transparent px-1.5 py-1 shadow-none backdrop-blur-0 transition-all duration-200 ease-out hover:border-line/70 hover:bg-bg/90 hover:shadow-lg hover:shadow-black/10 hover:backdrop-blur"
        onPointerEnter={expandChrome}
        onPointerLeave={scheduleCollapse}
        onFocus={expandChrome}
        onBlur={scheduleCollapse}
      >
        <Link
          to={getAppLogoHref()}
          className="group font-mono text-sm font-semibold text-fg transition-colors hover:text-athena-400"
          title="Go to AthenaLabs"
        >
          athena<span className="text-athena-400 transition-colors group-hover:text-fg">labs</span>
        </Link>
        <div className={breadcrumbSegmentClass(showFullBreadcrumb && (!!activeTeam || teamReadFailed), 'delay-200')}>
          {activeTeam ? (
            <>
              <span className="text-fg-subtle">/</span>
              <Link
                to="/app/settings?tab=team"
                aria-current={isTeamSettings ? 'page' : undefined}
                className="max-w-[14rem] truncate text-[11px] text-fg-muted transition-colors hover:text-fg aria-[current=page]:text-fg"
                title="Open team settings"
              >
                {activeTeam.name}
              </Link>
            </>
          ) : teamReadFailed ? (
            <>
              <span className="text-fg-subtle">/</span>
              <RetryButton
                type="button"
                className="text-[11px]"
                onClick={() => teamsQuery.refetch()}
              >
                Retry team
              </RetryButton>
            </>
          ) : null}
        </div>

        <div className={breadcrumbSegmentClass(showFullBreadcrumb, 'delay-100', 'delay-75')}>
          <span className="text-fg-subtle">/</span>
          <Link
            to="/app/labs"
            aria-current={location.pathname === '/app/labs' ? 'page' : undefined}
            className="flex items-center gap-1.5 whitespace-nowrap text-[11px] text-fg-muted transition-colors hover:text-fg aria-[current=page]:text-fg"
          >
            <FlaskConical className="h-3 w-3" />
            Labs
          </Link>
        </div>

        <div className={breadcrumbSegmentClass(showLabBreadcrumb, 'delay-0', 'delay-150')}>
          {displayLab ? (
            <>
              <span className="text-fg-subtle">/</span>
              <span
                className="max-w-[14rem] truncate text-[11px] text-fg"
                title={displayLab.name}
              >
                {displayLab.name}
              </span>
            </>
          ) : null}
        </div>
      </nav>

      <div className="pointer-events-auto flex min-w-0 items-center gap-2 rounded-lg border border-transparent bg-transparent px-1.5 py-1 shadow-none backdrop-blur-0 transition-all duration-200 ease-out hover:border-line/70 hover:bg-bg/90 hover:shadow-lg hover:shadow-black/10 hover:backdrop-blur">
        {!hasUserSnapshot && userQuery.isError ? (
          <RetryButton
            type="button"
            className="text-xs"
            onClick={() => userQuery.refetch()}
          >
            Retry account
          </RetryButton>
        ) : !hasUserSnapshot ? (
          <span aria-hidden="true" className="hidden h-5 w-24 sm:inline-block" />
        ) : (
          <Link
            to="/app/settings"
            aria-current={location.pathname.startsWith('/app/settings') ? 'page' : undefined}
            className="flex min-w-0 items-center gap-2 text-fg-muted transition-colors hover:text-fg aria-[current=page]:text-fg"
            title="Open profile and settings"
          >
            <span className="flex h-5 w-5 flex-shrink-0 items-center justify-center rounded bg-athena-500/15 text-[11px] font-medium text-athena-300">
              {getInitial(user.display_name, user.email)}
            </span>
            <span className="hidden max-w-[12rem] truncate text-xs sm:inline">
              {user.display_name || user.email?.split('@')[0] || 'Profile'}
            </span>
          </Link>
        )}
        <button
          onClick={handleLogout}
          className="flex h-6 w-6 flex-shrink-0 items-center justify-center rounded text-fg-muted transition-colors hover:text-error"
          title="Sign out"
          type="button"
        >
          <LogOut className="h-3.5 w-3.5" />
        </button>
      </div>
    </div>
  )
}
