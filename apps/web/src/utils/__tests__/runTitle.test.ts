import { describe, expect, it } from 'vitest'

import { formatRunTitle } from '../runTitle'

describe('formatRunTitle', () => {
  it('uses one canonical label for named and unnamed runs', () => {
    expect(formatRunTitle(50, 'Evaluation')).toBe('#50 · Evaluation')
    expect(formatRunTitle(51, null)).toBe('#51 · Run')
    expect(formatRunTitle(52, '   ')).toBe('#52 · Run')
    expect(formatRunTitle(53, '  Trimmed name  ')).toBe('#53 · Trimmed name')
  })
})
