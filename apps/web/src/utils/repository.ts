export interface ParsedRepoLocation {
  host: string
  path: string
}

const SCP_REMOTE_RE = /^(?:(?<user>[^@/\s]+)@)?(?<host>[^:/\s]+):(?<path>[^\s].*)$/

function stripRepoSuffixes(value: string): string {
  let trimmed = value.trim().replace(/\\/g, '/').replace(/\/+$/g, '')
  if (trimmed.toLowerCase().endsWith('.git')) {
    trimmed = trimmed.slice(0, -4)
  }
  return trimmed.replace(/\/+$/g, '')
}

function normalizePath(path: string): string {
  return stripRepoSuffixes(path).split('/').filter(Boolean).join('/')
}

export function parseRepoLocation(repoUrl: string | null | undefined): ParsedRepoLocation | null {
  const raw = String(repoUrl ?? '').trim()
  if (!raw) return null

  try {
    const parsed = new URL(raw)
    if (parsed.hostname) {
      const path = normalizePath(parsed.pathname)
      if (!path) return null
      return {
        host: parsed.hostname.toLowerCase(),
        path,
      }
    }
  } catch {
    // Fall through to scp/canonical parsing.
  }

  const scpMatch = raw.match(SCP_REMOTE_RE)
  if (scpMatch?.groups?.host && scpMatch.groups.path) {
    const path = normalizePath(scpMatch.groups.path)
    if (!path) return null
    return {
      host: scpMatch.groups.host.toLowerCase(),
      path,
    }
  }

  const normalized = stripRepoSuffixes(raw)
  const firstSlash = normalized.indexOf('/')
  if (firstSlash <= 0) return null
  const host = normalized.slice(0, firstSlash).toLowerCase()
  const path = normalizePath(normalized.slice(firstSlash + 1))
  if (!host || !path) return null
  return { host, path }
}

/** Invalid remote text remains displayable; only parsed remotes produce links. */
export function repoDisplayName(repoUrl: string | null | undefined): string | null {
  const text = repoUrl?.trim()
  if (!text) return null
  const location = parseRepoLocation(text)
  return location ? location.path.split('/').at(-1)! : text
}
