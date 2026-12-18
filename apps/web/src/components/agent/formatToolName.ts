/** Convert a canonical tool name to a human-readable display name. */
export function formatToolName(raw: string): string {
  let name = raw

  // Strip athena_ prefix
  name = name.replace(/^athena_/, '')

  // Replace underscores with spaces and title-case each word
  return name
    .split('_')
    .map(word => word.charAt(0).toUpperCase() + word.slice(1))
    .join(' ')
}
