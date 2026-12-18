/**
 * Simple utility for conditionally joining class names.
 * Similar to clsx/classnames but minimal.
 */
export function cn(...classes: (string | boolean | undefined | null)[]): string {
  return classes.filter(Boolean).join(' ')
}
