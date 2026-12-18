import {
  commandFromSegments,
  FLAG_CONTINUATION,
  shellQuoteArgument,
  type CliCommand,
  type CommandSegment,
} from '@/utils/cliCommand'

/**
 * CLI default for `--limit`, mirrored from
 * packages/athena-daemon-runtime-service/src/cli/endpoint.rs (`--limit`, default 1).
 */
const DEFAULT_RUNNER_LIMIT = 1

export interface RunnerAttachCommandInput {
  serverUrl: string
  /** One-time compute identity enrollment token, as returned by create/rotate. */
  computeToken: string
  backends: string[]
}

/**
 * Build the noninteractive `athena runner start` command. The compute token
 * identifies the durable identity; the process enrolls itself as an endpoint.
 *
 * Emitted as multi-line shell (backslash continuations, one flag per line):
 * the uuid/token values have no natural break points, so a single line either
 * clips or wraps mid-token. Copying yields the same valid multi-line command.
 * Sync hints stay single-line.
 */
export function runnerAttachCommand({
  serverUrl,
  computeToken,
  backends,
}: RunnerAttachCommandInput): CliCommand {
  const segments: CommandSegment[] = [
    { text: 'athena', tone: 'cmd' },
    { text: ' runner start', tone: 'plain' },
    { text: FLAG_CONTINUATION, tone: 'plain' },
    { text: '--server ', tone: 'flag' },
    { text: shellQuoteArgument(serverUrl), tone: 'value' },
    { text: FLAG_CONTINUATION, tone: 'plain' },
    { text: '--compute-token ', tone: 'flag' },
    { text: shellQuoteArgument(computeToken), tone: 'value' },
  ]
  for (const backend of backends) {
    segments.push(
      { text: FLAG_CONTINUATION, tone: 'plain' },
      { text: '--backend ', tone: 'flag' },
      { text: shellQuoteArgument(backend), tone: 'value' },
    )
  }
  // The identity is already bound to a pool. --limit applies once to the
  // endpoint process, across every backend declared above.
  segments.push(
    { text: FLAG_CONTINUATION, tone: 'plain' },
    { text: '--limit ', tone: 'flag' },
    { text: String(DEFAULT_RUNNER_LIMIT), tone: 'value' },
  )
  return {
    command: commandFromSegments(segments),
    segments,
  }
}
