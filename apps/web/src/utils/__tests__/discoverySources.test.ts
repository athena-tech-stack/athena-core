import { describe, expect, it } from 'vitest'

import {
  attachmentDiscoverySourceId,
} from '@/utils/discoverySources'

describe('discoverySources', () => {
  it('builds canonical attachment discovery source ids', () => {
    expect(attachmentDiscoverySourceId(' 33333333-3333-3333-3333-333333333333 ')).toBe(
      'attachment:33333333-3333-3333-3333-333333333333',
    )
  })

  it('rejects missing source owner ids', () => {
    expect(() => attachmentDiscoverySourceId('')).toThrow('attachmentId is required')
  })
})
