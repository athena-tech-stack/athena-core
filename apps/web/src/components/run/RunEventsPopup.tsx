import RunPopupContainer from './RunPopupContainer'
import EventLog from '@/components/panels/EventLog'
import type { Event } from '@/types'

interface RunEventsPopupProps {
  visible?: boolean
  events: Event[]
  isLoading: boolean
  isUnavailable?: boolean
  rightOffset: number
  hasNextPage?: boolean
  isFetchingNextPage?: boolean
  onLoadMore?: () => void
  onRetry?: () => void
}

export default function RunEventsPopup({
  visible = true,
  events,
  isLoading,
  isUnavailable,
  rightOffset,
  hasNextPage,
  isFetchingNextPage,
  onLoadMore,
  onRetry,
}: RunEventsPopupProps) {
  return (
    <RunPopupContainer
      ariaLabel="Events"
      rightOffset={rightOffset}
    >
      <EventLog
        visible={visible}
        events={events}
        isLoading={isLoading}
        isUnavailable={isUnavailable}
        hasNextPage={hasNextPage}
        isFetchingNextPage={isFetchingNextPage}
        onLoadMore={onLoadMore}
        onRetry={onRetry}
      />
    </RunPopupContainer>
  )
}
