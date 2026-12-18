interface PythonCellPayload {
  stdout?: string
  stderr?: string
  result?: string | null
  error?: string | null
  reset_reason?: string | null
  display_outputs?: unknown[]
  display_outputs_truncated?: boolean
}

type MimeBundle = Record<string, unknown>

function parsePythonCellPayload(content: string): PythonCellPayload | null {
  try {
    const parsed: unknown = JSON.parse(content)
    if (!parsed || typeof parsed !== 'object' || Array.isArray(parsed)) return null
    const obj = parsed as Record<string, unknown>
    const hasKnownKey =
      'stdout' in obj ||
      'stderr' in obj ||
      'result' in obj ||
      'error' in obj ||
      'display_outputs' in obj ||
      'reset_reason' in obj
    if (!hasKnownKey) return null
    return {
      stdout: typeof obj.stdout === 'string' ? obj.stdout : undefined,
      stderr: typeof obj.stderr === 'string' ? obj.stderr : undefined,
      result: typeof obj.result === 'string' ? obj.result : null,
      error: typeof obj.error === 'string' ? obj.error : null,
      reset_reason: typeof obj.reset_reason === 'string' ? obj.reset_reason : null,
      display_outputs: Array.isArray(obj.display_outputs) ? obj.display_outputs : undefined,
      display_outputs_truncated: obj.display_outputs_truncated === true,
    }
  } catch {
    return null
  }
}

function parseDisplayBundle(raw: unknown): MimeBundle | null {
  if (typeof raw === 'string') {
    try {
      const parsed: unknown = JSON.parse(raw)
      if (parsed && typeof parsed === 'object' && !Array.isArray(parsed)) {
        return parsed as MimeBundle
      }
    } catch {
      return { 'text/plain': raw }
    }
  }
  if (raw && typeof raw === 'object' && !Array.isArray(raw)) {
    return raw as MimeBundle
  }
  return null
}

function renderDisplayFrame(raw: unknown, index: number) {
  const bundle = parseDisplayBundle(raw)
  if (!bundle) return null

  const png = typeof bundle['image/png'] === 'string' ? bundle['image/png'] : null
  const jpeg = typeof bundle['image/jpeg'] === 'string' ? bundle['image/jpeg'] : null
  const plain = typeof bundle['text/plain'] === 'string' ? bundle['text/plain'] : null

  if (png) {
    return (
      <img
        key={index}
        src={`data:image/png;base64,${png}`}
        alt={plain ?? `Python display output ${index + 1}`}
        className="max-h-60 max-w-full rounded border border-line bg-bg"
      />
    )
  }
  if (jpeg) {
    return (
      <img
        key={index}
        src={`data:image/jpeg;base64,${jpeg}`}
        alt={plain ?? `Python display output ${index + 1}`}
        className="max-h-60 max-w-full rounded border border-line bg-bg"
      />
    )
  }
  if (plain) {
    return (
      <pre
        key={index}
        className="text-xs text-fg-muted whitespace-pre-wrap break-all font-mono bg-bg-tertiary rounded p-2"
      >
        {plain}
      </pre>
    )
  }
  return (
    <pre
      key={index}
      className="text-xs text-fg-muted whitespace-pre-wrap break-all font-mono bg-bg-tertiary rounded p-2"
    >
      {JSON.stringify(bundle, null, 2)}
    </pre>
  )
}

export default function PythonCellResultView({
  content,
  isError,
}: {
  content: string
  isError: boolean
}) {
  const payload = parsePythonCellPayload(content)
  if (!payload) {
    return (
      <pre
        className={`text-xs whitespace-pre-wrap break-all font-mono rounded p-2 ${
          isError ? 'text-error bg-error/5 border border-error/20' : 'text-fg-muted bg-bg-tertiary'
        }`}
      >
        {content}
      </pre>
    )
  }

  const hasStdout = Boolean(payload.stdout)
  const hasStderr = Boolean(payload.stderr)
  const hasResult = Boolean(payload.result)
  const hasError = Boolean(payload.error)
  const hasDisplays = Boolean(payload.display_outputs?.length)
  const hasAnyOutput = hasStdout || hasStderr || hasResult || hasError || hasDisplays

  return (
    <div className="space-y-2">
      {payload.reset_reason ? (
        <div className="text-[11px] text-amber-400">
          Kernel reset: {payload.reset_reason}
        </div>
      ) : null}

      {hasStdout ? (
        <pre className="text-xs text-fg-muted whitespace-pre-wrap break-all font-mono bg-bg-tertiary rounded p-2">
          {payload.stdout}
        </pre>
      ) : null}

      {hasResult ? (
        <div>
          <div className="text-[10px] uppercase tracking-wider text-fg-subtle mb-1">Return</div>
          <pre className="text-xs text-fg whitespace-pre-wrap break-all font-mono bg-bg-tertiary rounded p-2">
            {payload.result}
          </pre>
        </div>
      ) : null}

      {hasDisplays ? (
        <div className="space-y-1.5">
          <div className="text-[10px] uppercase tracking-wider text-fg-subtle">Display</div>
          {payload.display_outputs?.map((frame, index) => renderDisplayFrame(frame, index))}
        </div>
      ) : null}

      {payload.display_outputs_truncated ? (
        <div className="text-[11px] text-fg-subtle italic">
          Additional display outputs were truncated.
        </div>
      ) : null}

      {hasStderr ? (
        <div>
          <div className="text-[10px] uppercase tracking-wider text-amber-400 mb-1">Stderr</div>
          <pre className="text-xs text-amber-300/90 whitespace-pre-wrap break-all font-mono bg-amber-500/5 border border-amber-500/20 rounded p-2">
            {payload.stderr}
          </pre>
        </div>
      ) : null}

      {hasError ? (
        <div>
          <div className="text-[10px] uppercase tracking-wider text-error mb-1">Error</div>
          <pre className="text-xs text-error whitespace-pre-wrap break-all font-mono bg-error/5 border border-error/20 rounded p-2">
            {payload.error}
          </pre>
        </div>
      ) : null}

      {!hasAnyOutput ? (
        <div className="text-xs text-fg-subtle italic">Completed with no output.</div>
      ) : null}
    </div>
  )
}
