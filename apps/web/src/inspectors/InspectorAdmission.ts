import type { InspectorSessionBootstrap } from '@/types/inspector'

/** Selection owns admission; the frame owns lifetime. Retained scopes keep their work. */
export class InspectorAdmission {
  private runs = new Set<string>()
  private bootstrap: InspectorSessionBootstrap | null = null
  private error: string | null = null
  private readonly waiting = new Set<() => void>()
  private readonly leases = new Map<AbortController, string[]>()

  get runIds(): string[] { return [...this.runs] }

  update(runIds: string[], bootstrap: InspectorSessionBootstrap | null, error: string | null): void {
    // A pending selection has not reached the frame yet. Commit membership
    // atomically with admission, so A -> pending B -> A preserves A's owners.
    if (bootstrap || !runIds.length) this.runs = new Set(bootstrap?.runs.map(run => run.id) ?? [])
    this.bootstrap = bootstrap
    this.error = error
    for (const [controller, ids] of this.leases) {
      if (ids.some(id => !this.runs.has(id))) controller.abort()
    }
    for (const notify of this.waiting) notify()
  }

  acquire(runIds: string[], lifetime: AbortSignal): { signal: AbortSignal; release: () => void } {
    const controller = new AbortController()
    this.leases.set(controller, runIds)
    if (runIds.some(id => !this.runs.has(id))) controller.abort()
    const signal = AbortSignal.any([controller.signal, lifetime])
    const release = () => { this.leases.delete(controller); signal.removeEventListener('abort', release) }
    signal.addEventListener('abort', release, { once: true })
    if (signal.aborted) release()
    return { signal, release }
  }

  async ready(signal: AbortSignal): Promise<InspectorSessionBootstrap> {
    signal.throwIfAborted()
    if (this.error) throw new Error(this.error)
    if (this.bootstrap) return this.bootstrap
    return new Promise((resolve, reject) => {
      const check = () => {
        if (!signal.aborted && !this.error && !this.bootstrap) return
        this.waiting.delete(check)
        signal.removeEventListener('abort', check)
        if (signal.aborted) reject(signal.reason)
        else if (this.error) reject(new Error(this.error))
        else resolve(this.bootstrap!)
      }
      this.waiting.add(check)
      signal.addEventListener('abort', check, { once: true })
      check()
    })
  }
}
