import { useRealTime } from '@/context/RealTimeContext'
import { Wifi } from 'lucide-react'

interface ConnectionStatusIndicatorProps {
  className?: string
  showLabel?: boolean
}

export function ConnectionStatusIndicator({
  className = '',
  showLabel = false,
}: ConnectionStatusIndicatorProps) {
  const { connectionState, activeRunIds } = useRealTime()

  // Don't show anything if no active run
  if (activeRunIds.length === 0) return null

  if (connectionState.phase === 'connected') {
    return (
      <div className={`flex items-center gap-1.5 ${className}`} title="Real-time updates active">
        <Wifi className="w-3 h-3 text-success" />
        {showLabel && <span className="text-xs text-fg-muted">Live</span>}
      </div>
    )
  }

  if (connectionState.phase === 'connecting') {
    return (
      <div className={`flex items-center gap-1.5 ${className}`} title="Connecting to real-time updates...">
        <Wifi className="w-3 h-3 text-warning animate-pulse" />
        {showLabel && <span className="text-xs text-fg-muted">Connecting</span>}
      </div>
    )
  }

  if (connectionState.phase === 'retrying') {
    return (
      <div className={`flex items-center gap-1.5 ${className}`} title="Reconnecting...">
        <Wifi className="w-3 h-3 text-warning animate-pulse" />
        {showLabel && <span className="text-xs text-fg-muted">Reconnecting</span>}
      </div>
    )
  }

  // Idle is neutral, and terminal failures are not user-recoverable by
  // repeating the same watch request. Retryable failures use the reconnecting
  // state above and recover automatically.
  return null
}
