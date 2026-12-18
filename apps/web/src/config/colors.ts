import { sharedTheme, palette } from '@athena/frontend/tokens.js'

/**
 * Centralized color constants for consistent status styling across the app.
 */

/**
 * Status colors for nodes, edges, and badges.
 * These map workflow status values to their visual representation.
 */
export const STATUS_COLORS = {
  pending: sharedTheme.colors.line.DEFAULT,    // Gray - not yet started
  pending_placement: palette.blue400, // Blue - queued for compute placement
  context_pending: palette.blue400, // Blue - blocked before placement (for example, compute pool resolution)
  dispatched: palette.blue400, // Blue - claimed by runner, waiting to start
  running: sharedTheme.colors.athena[500],    // Gold - in progress
  killing: palette.orange500,    // Orange - stopping
  succeeded: sharedTheme.colors.success.DEFAULT,  // Green - completed successfully
  failed: sharedTheme.colors.error.DEFAULT,     // Red - error/failure
  skipped: sharedTheme.colors.fg.subtle,    // Gray - intentionally not executed
  disconnected: palette.orange500, // Orange - daemon lost
  killed: sharedTheme.colors.fg.subtle,      // Gray - manually stopped
} as const

export type StatusColor = typeof STATUS_COLORS[keyof typeof STATUS_COLORS]
export type StatusKey = keyof typeof STATUS_COLORS

/**
 * Get color for a given status, with fallback to pending.
 */
export function getStatusColor(status: string): string {
  return STATUS_COLORS[status as StatusKey] ?? STATUS_COLORS.pending
}
