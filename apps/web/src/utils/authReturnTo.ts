const GUEST_ONLY_PATHS = new Set(['/login', '/register', '/forgot-password', '/waitlist'])

/** Keep post-login navigation within this deployment and off guest-only routes. */
export function safeReturnTo(value: string | null): string {
  if (!value || !value.startsWith('/') || value.startsWith('//') || /[\\\r\n]/.test(value)) {
    return '/app/labs'
  }
  const pathname = value.split(/[?#]/, 1)[0].replace(/\/+$/, '') || '/'
  if (GUEST_ONLY_PATHS.has(pathname)) {
    return '/app/labs'
  }
  return value
}
