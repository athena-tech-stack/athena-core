/** Stable selected interactive surface. Uses a fixed color so nested
 * panel backgrounds do not change the perceived tile color. */
export const SELECTED_CHECKOUT_SURFACE_CLASS =
  'border-athena-500/30 bg-[#171511] shadow-[0_0_0_1px_rgba(251,191,36,0.12)]'

export const SELECTED_SESSION_SURFACE_CLASS = SELECTED_CHECKOUT_SURFACE_CLASS

/** Bright gold treatment for the active/selected checkout card. */
export function checkoutBoxClass(isSelected: boolean): string {
  if (isSelected) {
    return SELECTED_CHECKOUT_SURFACE_CLASS
  }
  return 'border-line bg-bg/50'
}
