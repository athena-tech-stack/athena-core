import { describe, expect, it } from 'vitest'
import { safeReturnTo } from '../authReturnTo'

describe('post-login destination', () => {
  it('preserves a local OAuth consent request', () => {
    expect(safeReturnTo('/auth/mcp?client_id=123&state=a')).toBe('/auth/mcp?client_id=123&state=a')
  })
  it.each([null, 'https://outside.test', '//outside.test', '/\\outside.test', '/\n/outside.test'])('rejects navigation outside the application: %s', (value) => {
    expect(safeReturnTo(value)).toBe('/app/labs')
  })
  it.each(['/login', '/login/', '/login?return_to=%2Fapp%2Flabs', '/register', '/forgot-password', '/waitlist'])('rejects guest-only redirect targets: %s', (value) => {
    expect(safeReturnTo(value)).toBe('/app/labs')
  })
})
