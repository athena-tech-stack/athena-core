import { describe, expect, it } from 'vitest'

import { execFileSync } from 'node:child_process'
import { syncCommand } from '@/utils/cliCommand'
import { runnerAttachCommand } from '../runnerCommand'

const serverUrl = 'https://athena.example.test:8443'

describe('runnerAttachCommand', () => {
  it('emits multi-line shell with one flag per continuation line, ending with the --limit default', () => {
    const { command } = runnerAttachCommand({
      serverUrl,
      computeToken: 'compute_token_abc',
      backends: ['docker', 'kubernetes'],
    })
    expect(command).toBe(
      'athena runner start \\\n'
      + `  --server ${serverUrl} \\\n`
      + '  --compute-token compute_token_abc \\\n'
      + '  --backend docker \\\n'
      + '  --backend kubernetes \\\n'
      + '  --limit 1',
    )
    // Every line but the last carries a shell continuation — valid when pasted.
    const lines = command.split('\n')
    for (const line of lines.slice(0, -1)) {
      expect(line.endsWith(' \\')).toBe(true)
    }
    expect(lines.at(-1)?.endsWith('\\')).toBe(false)
  })

  it('segments concatenate to the exact command', () => {
    const { command, segments } = runnerAttachCommand({
      serverUrl,
      computeToken: 'compute_token_abc',
      backends: ['docker'],
    })
    expect(segments.map((segment) => segment.text).join('')).toBe(command)
  })
})

describe('syncCommand', () => {
  it('emits a noninteractive sync command with the intended server and compute token', () => {
    const { command, segments } = syncCommand({ serverUrl, computeToken: 'compute_token_abc' })
    expect(command).toBe(
      'athena sync \\\n'
      + `  --server ${serverUrl} \\\n`
      + '  --compute-token compute_token_abc',
    )
    expect(segments.map((segment) => segment.text).join('')).toBe(command)
  })

  it('uses CLI server defaults in tokenless lab hints', () => {
    expect(syncCommand().command).toBe('athena sync')
    expect(syncCommand({ labName: 'sample' }).command)
      .toBe('athena sync --lab sample')
  })

  it('round trips quoted origins, tokens, and lab names through the shell as single arguments', () => {
    const quotedServer = "https://athena.example.test/a'b?x=1&y=2"
    const token = "token'; echo unexpected; '"
    const labName = "Alice's lab $(echo unexpected)"
    for (const [command, expected] of [
      [syncCommand({ serverUrl: quotedServer, computeToken: token, labName }).command,
        ['sync', '--server', quotedServer, '--compute-token', token, '--lab', labName]],
      [runnerAttachCommand({ serverUrl: quotedServer, computeToken: token, backends: ['docker'] }).command,
        ['runner', 'start', '--server', quotedServer, '--compute-token', token, '--backend', 'docker', '--limit', '1']],
    ] as const) {
      const output = execFileSync('/bin/sh', ['-c', `athena() { printf '%s\\0' "$@"; }; ${command}`])
      expect(output.toString().split('\0').slice(0, -1)).toEqual(expected)
    }
  })
})
