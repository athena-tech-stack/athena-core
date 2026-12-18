import { useField } from '@athena/frontend/useField'
import { useMemo, useState } from 'react'
import type { WorkflowInputSpec } from '@athena/contracts/generated/shared-contracts'

import {
  booleanWorkflowInputDraft,
  draftWithInput,
  integerWorkflowInputDraft,
  jsonWorkflowInputDraft,
  numberWorkflowInputDraft,
  runtimeInputKey,
  stringWorkflowInputDraft,
  workflowInputControl,
  workflowInputEnumOptions,
  workflowInputTypeLabel,
  type WorkflowInputDraft,
} from '@/utils/workflowInputs'

interface WorkflowInputsFormProps {
  workflowResetKey: string
  inputs: WorkflowInputSpec[]
  values: Record<string, WorkflowInputDraft>
  errors: Record<string, string>
  onChange: (name: string, value: WorkflowInputDraft) => void
}

interface WorkflowOutputsSummaryProps {
  outputs: string[]
}

const EMPTY_DRAFT: WorkflowInputDraft = { text: '', dirty: false }

const FIELD_CLASS =
  'w-full bg-bg border rounded-md px-2.5 py-1 text-sm font-mono text-fg ' +
  'placeholder:text-fg-subtle/60 focus:ring-1 outline-none transition-colors'

function fieldClass(showError: boolean): string {
  return `${FIELD_CLASS} ${
    showError
      ? 'border-error/50 focus:border-error focus:ring-error/20'
      : 'border-line/60 focus:border-athena-500 focus:ring-athena-500/20'
  }`
}

/**
 * Browser editor for a workflow's declared inputs. Drafts retain canonical
 * RuntimeInput messages; presentation defaults are never submitted unless the
 * user explicitly edits the field.
 */
export function WorkflowInputsForm({
  workflowResetKey,
  inputs,
  values,
  errors,
  onChange,
}: WorkflowInputsFormProps) {
  if (inputs.length === 0) return null
  return (
    <div>
      <h4 className="mb-2 font-semibold uppercase tracking-wider text-fg-subtle text-base">
        Inputs
      </h4>
      <div className="space-y-2.5">
        {inputs.map((spec) => (
          <InputField
            key={`${workflowResetKey}:${spec.name}`}
            spec={spec}
            draft={values[spec.name] ?? EMPTY_DRAFT}
            error={errors[spec.name]}
            onChange={(value) => onChange(spec.name, value)}
          />
        ))}
      </div>
    </div>
  )
}

/** Read-only declaration of the values a workflow will emit after a run. */
export function WorkflowOutputsSummary({ outputs }: WorkflowOutputsSummaryProps) {
  if (outputs.length === 0) return null

  return (
    <div>
      <h4 className="mb-2 font-semibold uppercase tracking-wider text-fg-subtle text-base">
        Outputs
      </h4>
      <ul className="space-y-1.5">
        {outputs.map((output) => (
          <li key={output} className="font-mono text-sm text-emerald-300">
            {output}
          </li>
        ))}
      </ul>
    </div>
  )
}

interface InputFieldProps {
  spec: WorkflowInputSpec
  draft: WorkflowInputDraft
  error?: string
  onChange: (value: WorkflowInputDraft) => void
}

function InputField({ spec, draft, error, onChange }: InputFieldProps) {
  const control = useMemo(() => workflowInputControl(spec), [spec])
  const options = useMemo(() => workflowInputEnumOptions(spec), [spec])
  const typeLabel = useMemo(() => workflowInputTypeLabel(spec), [spec])
  const [touched, setTouched] = useState(false)
  const showError = touched && !!error
  const field = useField({ description: !!spec.description, error: showError, required: spec.required })
  const source = draft.input?.source
  const booleanValue = source?.case === 'newValue' && source.value.kind.case === 'boolValue'
    ? source.value.kind.value
    : false
  const selectedOption = control === 'enum'
    ? options.find((option) => runtimeInputKey(option.input) === runtimeInputKey(draft.input))
    : undefined

  return (
    <div className="space-y-1">
      <div className="flex items-center gap-2">
        <label {...field.labelProps} className="font-mono text-sm text-athena-400">{spec.name}</label>
        {spec.required && (
          <span className="text-[9px] uppercase tracking-wide text-warning/70">required</span>
        )}
        {typeLabel && <span className="ml-auto text-xs text-fg-subtle">{typeLabel}</span>}
      </div>
      {spec.description && <p {...field.descriptionProps} className="text-xs text-fg-muted">{spec.description}</p>}

      {draft.readOnly ? (
        <input
          {...field.controlProps}
          type="text"
          value={draft.text}
          readOnly
          title="This declared default is applied by the server."
          className={fieldClass(false)}
        />
      ) : control === 'boolean' ? (
        <button
          {...field.controlProps}
          type="button"
          role="switch"
          aria-checked={booleanValue}
          onClick={() => onChange(booleanWorkflowInputDraft(!booleanValue))}
          onBlur={() => setTouched(true)}
          className={`relative h-5 w-10 rounded-full transition-colors ${
            booleanValue ? 'bg-athena-500/30' : 'bg-bg-tertiary'
          }`}
        >
          <div
            className={`absolute top-0.5 h-4 w-4 rounded-full transition-all ${
              booleanValue ? 'left-5 bg-athena-500' : 'left-0.5 bg-fg-subtle'
            }`}
          />
        </button>
      ) : control === 'enum' ? (
        <select
          {...field.controlProps}
          value={selectedOption?.key ?? ''}
          onChange={(event) => {
            const selected = options.find((option) => option.key === event.target.value)
            if (selected) onChange(draftWithInput(selected.input, selected.label))
          }}
          onBlur={() => setTouched(true)}
          className={fieldClass(showError)}
        >
          <option value="" disabled>Select…</option>
          {options.map((option) => (
            <option key={option.key} value={option.key}>{option.label}</option>
          ))}
        </select>
      ) : control === 'integer' ? (
        <input
          {...field.controlProps}
          type="text"
          inputMode="numeric"
          value={draft.text}
          placeholder="integer"
          onChange={(event) => onChange(integerWorkflowInputDraft(event.target.value))}
          onBlur={() => setTouched(true)}
          className={fieldClass(showError)}
        />
      ) : control === 'number' ? (
        <input
          {...field.controlProps}
          type="number"
          value={draft.text}
          placeholder="number"
          onChange={(event) => onChange(numberWorkflowInputDraft(event.target.value))}
          onBlur={() => setTouched(true)}
          className={fieldClass(showError)}
        />
      ) : control === 'string' ? (
        <input
          {...field.controlProps}
          type="text"
          value={draft.text}
          placeholder="text"
          onChange={(event) => onChange(stringWorkflowInputDraft(event.target.value))}
          onBlur={() => setTouched(true)}
          className={fieldClass(showError)}
        />
      ) : (
        <input
          {...field.controlProps}
          type="text"
          value={draft.text}
          placeholder="JSON value"
          onChange={(event) => onChange(jsonWorkflowInputDraft(event.target.value))}
          onBlur={() => setTouched(true)}
          className={fieldClass(showError)}
        />
      )}
      {showError && <p {...field.errorProps} className="text-xs text-error">{error}</p>}
    </div>
  )
}
