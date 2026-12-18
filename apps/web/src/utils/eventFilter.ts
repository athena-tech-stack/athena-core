/**
 * Event filter utilities for filtering events by type and name.
 *
 * IMPORTANT BEHAVIOR: When filter.names is set but event_name is null/undefined,
 * the event passes through. This allows filtering by name while still receiving
 * events that don't have names.
 */

import type { Event } from '@/types'

/**
 * Filter criteria for event subscriptions.
 */
export interface EventFilter {
  /** Filter by event type (exact match) */
  eventType?: string
  /** Filter by event name (must be in list, but null/undefined names pass through) */
  names?: string[]
  /** Filter by node ID (exact match) */
  nodeId?: string
}

/**
 * Check if an event matches the given filter.
 *
 * @param event - The event to check
 * @param filter - Optional filter criteria
 * @returns true if the event matches (or no filter provided)
 *
 * @example
 * // No filter - all events match
 * matchesEventFilter(event, undefined) // true
 *
 * @example
 * // Filter by event type
 * matchesEventFilter({ event_type: 'metric', ... }, { eventType: 'metric' }) // true
 * matchesEventFilter({ event_type: 'log', ... }, { eventType: 'metric' }) // false
 *
 * @example
 * // Filter by event name (null/undefined names pass through)
 * matchesEventFilter({ event_name: 'loss', ... }, { names: ['loss', 'acc'] }) // true
 * matchesEventFilter({ event_name: 'other', ... }, { names: ['loss', 'acc'] }) // false
 * matchesEventFilter({ event_name: null, ... }, { names: ['loss', 'acc'] }) // true (passes!)
 */
export function matchesEventFilter(event: Event, filter?: EventFilter): boolean {
  if (!filter) return true

  // Check event type filter (must match exactly if specified)
  if (filter.eventType && event.event_type !== filter.eventType) {
    return false
  }

  // Check node ID filter (must match exactly if specified)
  if (filter.nodeId && event.node_id && event.node_id !== filter.nodeId) {
    return false
  }

  // Check event name filter
  // IMPORTANT: If event_name is null/undefined, the event passes through
  // This preserves existing behavior where events without names are not filtered out
  if (filter.names && event.event_name && !filter.names.includes(event.event_name)) {
    return false
  }

  return true
}
