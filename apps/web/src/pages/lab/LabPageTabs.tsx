import type { LucideIcon } from 'lucide-react'
import { Bot, Brain, Code2, Cpu, Home, Key, Play, Settings } from 'lucide-react'
import { useLayoutEffect, useRef, useState } from 'react'

import { SELECTED_SESSION_SURFACE_CLASS } from '@/components/sessionCheckout'
import type { TabType } from '@/hooks/useLabPageSurfaceState'
import type { SessionSummary } from '@/types'

interface LabPageTabsProps {
  activeTab: TabType
  activeSession: SessionSummary | null
  sessionsLoading: boolean
  showAgent: boolean
  showSettings: boolean
  onTabChange: (tab: TabType) => void
  onToggleSessionPanel: () => void
}

interface TabButtonProps {
  tab: TabType
  label: string
  icon: LucideIcon
  activeTab: TabType
  onTabChange: (tab: TabType) => void
}

function TabButton({
  tab,
  label,
  icon: Icon,
  activeTab,
  onTabChange,
}: TabButtonProps) {
  const selected = activeTab === tab
  const toneClass = selected ? 'text-fg' : 'text-fg-muted hover:text-fg'
  const buttonClass = [
    'relative flex h-full items-center gap-1.5 whitespace-nowrap px-2.5 text-[11px] font-medium',
    'transition-colors',
    toneClass,
  ].join(' ')
  return (
    <button
      type="button"
      aria-current={selected ? 'page' : undefined}
      onClick={() => onTabChange(tab)}
      className={buttonClass}
    >
      <Icon className="w-3.5 h-3.5" />
      {label}
    </button>
  )
}

export function LabPageTabs({
  activeTab,
  activeSession,
  sessionsLoading,
  showAgent,
  showSettings,
  onTabChange,
  onToggleSessionPanel,
}: LabPageTabsProps) {
  const tabsRef = useRef<HTMLDivElement>(null)
  const [indicator, setIndicator] = useState<{ left: number; width: number } | null>(null)

  useLayoutEffect(() => {
    const tabs = tabsRef.current
    if (!tabs) return

    const measure = () => {
      const selected = tabs.querySelector<HTMLButtonElement>('[aria-current="page"]')
      setIndicator(selected ? { left: selected.offsetLeft, width: selected.offsetWidth } : null)
    }
    measure()
    const observer = new ResizeObserver(measure)
    observer.observe(tabs)
    tabs.querySelectorAll('button').forEach((button) => observer.observe(button))
    return () => observer.disconnect()
  }, [activeTab, showSettings])

  const pillLabel = activeSession?.title.trim() ?? ''
  const sessionPillClass = [
    'inline-flex h-[26px] max-w-[11rem] min-w-0 items-center',
    'rounded-[13px] border px-2.5 font-mono text-xs text-athena-400',
    'transition-colors hover:text-athena-300',
    SELECTED_SESSION_SURFACE_CLASS,
  ].join(' ')
  const agentButtonBaseClass = [
    'flex h-[26px] w-[26px] items-center justify-center rounded-[12px]',
    'border transition-all',
  ].join(' ')
  const agentButtonStateClass = sessionsLoading
    ? 'cursor-wait border-line bg-bg-secondary text-fg-subtle'
    : showAgent
      ? `${SELECTED_SESSION_SURFACE_CLASS} text-athena-400`
      : [
          'bg-bg-secondary text-fg-muted border-line',
          'hover:text-fg hover:bg-bg-tertiary hover:border-line-hover',
        ].join(' ')

  return (
    <section className="border-b border-line flex-shrink-0">
      <div className="mx-auto flex h-12 max-w-5xl items-center justify-between px-6">
        <div ref={tabsRef} className="relative -mx-2.5 flex h-full items-stretch">
          <TabButton
            tab="runs"
            label="Home"
            icon={Home}
            activeTab={activeTab}
            onTabChange={onTabChange}
          />
          <TabButton
            tab="workspace"
            label="Workspace"
            icon={Code2}
            activeTab={activeTab}
            onTabChange={onTabChange}
          />
          <TabButton
            tab="runsView"
            label="Runs"
            icon={Play}
            activeTab={activeTab}
            onTabChange={onTabChange}
          />
          <TabButton tab="notes" label="Memory" icon={Brain} activeTab={activeTab} onTabChange={onTabChange} />
          <TabButton
            tab="compute"
            label="Compute"
            icon={Cpu}
            activeTab={activeTab}
            onTabChange={onTabChange}
          />
          <TabButton
            tab="credentials"
            label="Credentials"
            icon={Key}
            activeTab={activeTab}
            onTabChange={onTabChange}
          />
          {showSettings ? (
            <TabButton
              tab="settings"
              label="Settings"
              icon={Settings}
              activeTab={activeTab}
              onTabChange={onTabChange}
            />
          ) : null}
          {indicator ? (
            <span
              aria-hidden="true"
              className="pointer-events-none absolute bottom-[-1px] left-0 h-0.5 rounded-full bg-athena-500 transition-[transform,width] duration-200 ease-out motion-reduce:transition-none"
              style={{ transform: `translateX(${indicator.left}px)`, width: indicator.width }}
            />
          ) : null}
        </div>
        <div className="flex items-center gap-1.5">
          {pillLabel ? (
            <button
              type="button"
              onClick={() => onTabChange('runs')}
              className={sessionPillClass}
              title={pillLabel}
            >
              <span className="truncate">{pillLabel}</span>
            </button>
          ) : null}
          <button
            type="button"
            onClick={onToggleSessionPanel}
            disabled={sessionsLoading}
            className={`${agentButtonBaseClass} ${agentButtonStateClass}`}
            title={sessionsLoading ? 'Loading sessions' : 'Toggle agent'}
          >
            <Bot className="w-3 h-3" />
          </button>
        </div>
      </div>
    </section>
  )
}
