export type AthenaProductEntry = 'core'

export const ATHENA_PRODUCT_ENTRY: AthenaProductEntry = 'core'

export function isCoreProduct(): boolean {
  return true
}

export function isProductOverlayEntry(): boolean {
  return false
}

export const PRODUCT_OVERLAY_SURFACES_ENABLED = false

export function hasProductOverlaySurfaces(): boolean {
  return PRODUCT_OVERLAY_SURFACES_ENABLED
}
