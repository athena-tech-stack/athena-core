export const DEFAULT_APP_REDIRECT = '/app/labs'

const INTERNAL_APP_ORIGIN = 'https://athena.invalid'

export function sanitizeInternalAppPath(
  next: string | null | undefined,
  fallback = DEFAULT_APP_REDIRECT,
): string {
  if (!next) {
    return fallback
  }

  if (next.trim() !== next || next.includes('\\') || !next.startsWith('/')) {
    return fallback
  }

  try {
    const parsed = new URL(next, INTERNAL_APP_ORIGIN)
    if (parsed.origin !== INTERNAL_APP_ORIGIN) {
      return fallback
    }

    const { pathname, search, hash } = parsed
    if (pathname !== '/app' && !pathname.startsWith('/app/')) {
      return fallback
    }

    return `${pathname}${search}${hash}`
  } catch {
    return fallback
  }
}
