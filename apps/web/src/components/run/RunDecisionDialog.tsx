import { useState } from 'react'
import { formatApiErrorMessage } from '@/api/client'
import { parseRunDecision, type RunDecision } from '@/api/runDecision'
import { formatRawJson } from '@/components/gates/formatRawJson'
import StandardDialog from '@/components/ui/StandardDialog'

interface Props {
  title: string
  action: string
  schema: string
  onSubmit: (input: RunDecision) => Promise<unknown>
  onClose: () => void
}

export default function RunDecisionDialog({ title, action, schema, onSubmit, onClose }: Props) {
  const [text, setText] = useState('')
  const [error, setError] = useState('')
  const [pending, setPending] = useState(false)

  async function submit() {
    setError('')
    setPending(true)
    try {
      await onSubmit(parseRunDecision(text))
      onClose()
    } catch (cause) {
      setError(formatApiErrorMessage(cause, 'The decision could not be submitted.'))
    } finally {
      setPending(false)
    }
  }

  return (
    <StandardDialog
      title={title}
      onClose={() => { if (!pending) onClose() }}
      footer={(
        <>
          <button type="button" className="btn-secondary btn-sm" disabled={pending} onClick={onClose}>Cancel</button>
          <button type="button" className="btn-primary btn-sm" disabled={pending} onClick={() => void submit()}>{action}</button>
        </>
      )}
    >
      <p className="text-sm text-fg-muted mb-2">Submit a JSON object matching this schema.</p>
      <pre className="max-h-48 overflow-auto whitespace-pre-wrap break-words rounded border border-line bg-bg-secondary p-3 text-xs">{formatRawJson(schema)}</pre>
      <label className="mt-4 block text-sm font-medium">
        Decision
        <textarea
          autoFocus
          rows={5}
          spellCheck={false}
          className="mt-1 w-full rounded border border-line bg-bg p-3 font-mono text-sm"
          placeholder="{}"
          value={text}
          disabled={pending}
          onChange={event => setText(event.target.value)}
        />
      </label>
      {error && <p role="alert" className="mt-2 text-sm text-error">{error}</p>}
    </StandardDialog>
  )
}
