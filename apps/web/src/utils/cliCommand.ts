export interface CommandSegment {
  text: string
  tone: 'cmd' | 'flag' | 'value' | 'plain'
}

export interface CliCommand {
  command: string
  segments: CommandSegment[]
}

/** Shell line continuation + two-space indent for the next flag line. */
export const FLAG_CONTINUATION = ' \\\n  '

export function shellQuoteArgument(value: string): string {
  if (/^[A-Za-z0-9_@%+=:,./-]+$/.test(value)) return value
  return `'${value.replace(/'/g, "'\\''")}'`
}

export function commandFromSegments(segments: CommandSegment[]): string {
  return segments.map((segment) => segment.text).join('')
}

/** Sync hints use CLI defaults; enrollment commands supply an explicit server. */
export function syncCommand({ serverUrl, computeToken, labName }: {
  serverUrl?: string
  computeToken?: string
  labName?: string
} = {}): CliCommand {
  const separator = computeToken === undefined ? ' ' : FLAG_CONTINUATION
  const segments: CommandSegment[] = [
    { text: 'athena', tone: 'cmd' },
    { text: ' sync', tone: 'plain' },
  ]
  for (const [flag, value] of [['--server', serverUrl], ['--compute-token', computeToken], ['--lab', labName]]) {
    if (value !== undefined) {
      segments.push(
        { text: separator, tone: 'plain' },
        { text: `${flag} `, tone: 'flag' },
        { text: shellQuoteArgument(value), tone: 'value' },
      )
    }
  }
  return { command: commandFromSegments(segments), segments }
}
