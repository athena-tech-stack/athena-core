const STALE_CHUNK_RELOAD_KEY = 'athena:stale-chunk-reload'

type ReloadStorage = Pick<Storage, 'getItem' | 'setItem'>
type ResetStorage = Pick<Storage, 'removeItem'>

export function reloadOnceForVitePreloadError(
  storage: ReloadStorage = window.sessionStorage,
  reload: () => void = () => window.location.reload(),
): boolean {
  try {
    if (storage.getItem(STALE_CHUNK_RELOAD_KEY)) return false
    storage.setItem(STALE_CHUNK_RELOAD_KEY, '1')
  } catch {
    return false
  }

  reload()
  return true
}

export function markStaleChunkRecoverySucceeded(
  storage: ResetStorage = window.sessionStorage,
): void {
  try {
    storage.removeItem(STALE_CHUNK_RELOAD_KEY)
  } catch {
    // Storage can be unavailable in privacy-restricted browser contexts.
  }
}
