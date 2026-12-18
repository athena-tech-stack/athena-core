import type { Event } from '@/types'

/**
 * Merge paginated durable event pages with live gRPC-Web journal events.
 * Deduplicates by event ID, returns in ascending global event-ID order.
 *
 * IDs are canonical decimal strings so ordering never loses precision in
 * JavaScript's Number range.
 */
export function mergeEvents(
  paginatedPages: Array<{ events: Event[] }> | undefined,
  liveEvents: Event[] | undefined
): Event[] {
  const byId = new Map<string, Event>()
  for (const page of paginatedPages ?? [])
    for (const e of page.events) byId.set(e.id, e)
  for (const e of liveEvents ?? []) byId.set(e.id, e)
  return Array.from(byId.values()).sort((a, b) => {
    if (a.id.length !== b.id.length) return a.id.length - b.id.length
    return a.id < b.id ? -1 : a.id > b.id ? 1 : 0
  })
}
