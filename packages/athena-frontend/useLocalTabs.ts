import { type KeyboardEvent, useId, useState } from 'react'

// Callers own selected state, panel mounting and data loading. Focus movement
// never activates a panel; native button Enter/Space still dispatch a click.
export function useLocalTabs<T extends string>(selected: T, onSelect: (tab: T) => void) {
  const id = useId()
  const [focused, setFocused] = useState<T>(selected)
  return {
    listProps: {
      role: 'tablist' as const,
      onKeyDown: (event: KeyboardEvent<HTMLElement>) => {
        if (!['ArrowLeft', 'ArrowRight', 'Home', 'End'].includes(event.key)) return
        const tabs = Array.from(event.currentTarget.querySelectorAll<HTMLButtonElement>('[role="tab"]:not(:disabled)'))
        const index = tabs.indexOf(event.target as HTMLButtonElement)
        if (index < 0) return
        event.preventDefault()
        const next = event.key === 'Home' ? 0 : event.key === 'End' ? tabs.length - 1
          : (index + (event.key === 'ArrowRight' ? 1 : -1) + tabs.length) % tabs.length
        tabs[next]?.focus()
      },
    },
    tabProps: (tab: T) => ({
      id: `${id}-tab-${tab}`,
      role: 'tab' as const,
      type: 'button' as const,
      tabIndex: tab === focused ? 0 : -1,
      'aria-selected': tab === selected,
      'aria-controls': `${id}-panel-${tab}`,
      onFocus: () => setFocused(tab),
      onClick: () => { setFocused(tab); onSelect(tab) },
    }),
    panelProps: (tab: T) => ({
      id: `${id}-panel-${tab}`,
      role: 'tabpanel' as const,
      'aria-labelledby': `${id}-tab-${tab}`,
      tabIndex: 0,
    }),
  }
}
