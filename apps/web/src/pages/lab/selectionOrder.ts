export interface SelectionIntent {
  isCurrent(): boolean
  /** Apply one step while retaining this intent for its continuation or rollback. */
  apply(effect: () => void): boolean
  /** Commit a final navigation at most once. */
  complete(effect: () => void): boolean
}

/** One order for route changes and asynchronous Session/Run selections. */
export function createSelectionOrder() {
  let version = 0
  return {
    invalidate: () => ++version,
    begin(): SelectionIntent {
      let captured = ++version
      const apply = (effect: () => void) => {
        if (captured !== version) return false
        version += 1
        effect()
        captured = version
        return true
      }
      return {
        isCurrent: () => captured === version,
        apply,
        complete(effect) {
          const accepted = apply(effect)
          if (accepted) captured = -1
          return accepted
        },
      }
    },
  }
}

export type SelectionOrder = ReturnType<typeof createSelectionOrder>
