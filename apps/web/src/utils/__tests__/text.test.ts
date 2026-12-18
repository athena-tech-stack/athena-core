import { describe, expect, it } from 'vitest'
import { limitTextCharacters } from '../text'

describe('Unicode character limits', () => {
  it.each([255, 500, 100000])('accepts %i astral characters without splitting surrogate pairs', maximum => {
    const accepted = '🧪'.repeat(maximum)
    expect(limitTextCharacters(accepted, maximum)).toBe(accepted)
    expect(limitTextCharacters(accepted + 'x', maximum)).toBe(accepted)
  })
  it('counts combining characters separately, as Rust chars does', () => {
    expect(limitTextCharacters('e\u0301🧪x', 3)).toBe('e\u0301🧪')
  })
})
