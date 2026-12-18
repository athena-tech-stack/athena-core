import { describe, expect, it } from 'vitest'

import type { Event } from '@/types'
import { mergeEvents } from '../mergeEvents'

function event(id: string): Event {
  return {
    id,
    run_id: 'run-1',
    run_sequence: id,
    execution_attempt_id: null,
    node_id: null,
    event_type: 'log',
    event_name: null,
    payload: {},
    created_at: '2026-07-28T00:00:00Z',
    display: {
      summary: id,
      severity: 'info',
      detail: null,
    },
  }
}

describe('mergeEvents', () => {
  it('orders global decimal event IDs without Number precision loss', () => {
    const events = mergeEvents(
      [{ events: [event('9007199254740993'), event('10')] }],
      [event('9007199254740992'), event('9')],
    )

    expect(events.map((entry) => entry.id)).toEqual([
      '9',
      '10',
      '9007199254740992',
      '9007199254740993',
    ])
  })

  it('deduplicates replayed events by their opaque string identity', () => {
    const historical = event('9007199254740993')
    const live = {
      ...historical,
      payload: { source: 'live' },
    }

    expect(mergeEvents([{ events: [historical] }], [live])).toEqual([live])
  })
})
