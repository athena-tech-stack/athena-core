const UUID_PATTERN = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i

function decodeJwtPayload(token: string): unknown {
  const parts = token.trim().split('.')
  if (parts.length !== 3 || !parts[1]) return null
  const base64 = parts[1].replace(/-/g, '+').replace(/_/g, '/')
  const padded = base64.padEnd(Math.ceil(base64.length / 4) * 4, '=')
  try {
    const bytes = Uint8Array.from(globalThis.atob(padded), (character) => character.charCodeAt(0))
    return JSON.parse(new TextDecoder().decode(bytes))
  } catch {
    return null
  }
}

/**
 * Returns a stable cache-isolation key for a well-formed Athena access token.
 *
 * This decoded claim is never an authorization decision. The server remains
 * authoritative for identity and access; the browser uses it only to prevent
 * one principal's cached private data from crossing an auth boundary.
 */
export function principalCacheKeyFromToken(token: string | null): string | null {
  if (!token) return null
  const payload = decodeJwtPayload(token)
  if (!payload || typeof payload !== 'object') return null
  const subject = Reflect.get(payload, 'sub')
  if (typeof subject !== 'string' || !UUID_PATTERN.test(subject)) return null
  return subject.toLowerCase()
}

