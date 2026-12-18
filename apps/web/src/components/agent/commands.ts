export interface Command {
  name: string
  aliases?: string[]
  description: string
  checked?: boolean
  requiresArgs?: boolean
}

/**
 * Filter commands by query string (matches name or aliases)
 */
export function filterCommands(query: string, commands: Command[]): Command[] {
  const q = query.toLowerCase()
  if (!q) return commands
  return commands.filter(cmd =>
    cmd.name.toLowerCase().startsWith(q) ||
    cmd.aliases?.some(alias => alias.toLowerCase().startsWith(q))
  )
}
