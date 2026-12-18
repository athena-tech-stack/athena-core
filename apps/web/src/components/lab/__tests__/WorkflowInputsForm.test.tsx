import { fireEvent, render, screen } from '@testing-library/react'
import { describe, expect, it, vi } from 'vitest'
import type { WorkflowInputSpec } from '@athena/contracts/generated/shared-contracts'

import { WorkflowInputsForm, WorkflowOutputsSummary } from '../WorkflowInputsForm'
import {
  jsonWorkflowInputDraft,
  seedWorkflowInputDraft,
  workflowInputCommands,
  workflowInputErrors,
  type WorkflowInputDraft,
} from '@/utils/workflowInputs'

function renderForm(
  inputs: WorkflowInputSpec[],
  values: Record<string, WorkflowInputDraft> = {},
  options?: { errors?: Record<string, string>; workflowResetKey?: string },
) {
  const onChange = vi.fn()
  render(
    <WorkflowInputsForm
      workflowResetKey={options?.workflowResetKey ?? 'workflow-a'}
      inputs={inputs}
      values={values}
      errors={options?.errors ?? {}}
      onChange={onChange}
    />,
  )
  return { onChange }
}

const integerInput = (overrides: Partial<WorkflowInputSpec> = {}): WorkflowInputSpec => ({
  name: 'seed',
  type: 'control_value',
  required: true,
  json_schema: { type: 'integer' },
  ...overrides,
})

describe('WorkflowInputsForm', () => {
  it('renders nothing when there are no declared inputs', () => {
    const { container } = render(
      <WorkflowInputsForm
        workflowResetKey="workflow-a"
        inputs={[]}
        values={{}}
        errors={{}}
        onChange={vi.fn()}
      />,
    )
    expect(container.firstChild).toBeNull()
  })

  it('uses the validation schema for production control_value inputs', () => {
    renderForm([integerInput()])
    expect(screen.getByText('seed')).toBeInTheDocument()
    expect(screen.getByText('required')).toBeInTheDocument()
    expect(screen.getByText('integer')).toBeInTheDocument()
    expect(screen.getByPlaceholderText('integer')).toBeInTheDocument()
  })

  it('shows an exact integer default as ordinary text, not its presentation envelope', () => {
    const spec = integerInput({
      required: false,
      default: { kind: 'integer', decimal: '26' },
    })
    renderForm([spec], { seed: seedWorkflowInputDraft(spec) })
    expect(screen.getByPlaceholderText('integer')).toHaveValue('26')
    expect(screen.queryByDisplayValue('{"kind":"integer","decimal":"26"}'))
      .not.toBeInTheDocument()
  })

  it('emits an arbitrary-precision integer RuntimeInput without Number coercion', () => {
    const { onChange } = renderForm([integerInput()])
    fireEvent.change(screen.getByPlaceholderText('integer'), {
      target: { value: '9007199254740993123456789' },
    })
    expect(onChange).toHaveBeenCalledWith('seed', expect.objectContaining({
      dirty: true,
      text: '9007199254740993123456789',
      input: expect.objectContaining({
        source: {
          case: 'newValue',
          value: expect.objectContaining({
            kind: {
              case: 'integerDecimal',
              value: '9007199254740993123456789',
            },
          }),
        },
      }),
    }))
  })

  it('uses the exact JSON editor for nullable primitives', () => {
    renderForm([integerInput({
      json_schema: { anyOf: [{ type: 'integer' }, { type: 'null' }] },
    })])
    expect(screen.getByPlaceholderText('JSON value')).toBeInTheDocument()
  })

  it.each([
    { anyOf: [{ type: 'integer' }, { type: 'string' }] },
    { oneOf: [{ type: 'integer' }, { type: 'string' }] },
    { type: ['integer', 'string'] },
    {},
  ])('allows a string override of an integer default under schema %j', (json_schema) => {
    const spec = integerInput({
      required: false,
      default: { kind: 'integer', decimal: '42' },
      json_schema,
    })
    const initial = seedWorkflowInputDraft(spec)
    const { onChange } = renderForm([spec], { seed: initial })
    const input = screen.getByPlaceholderText('JSON value')
    expect(input).toHaveValue('42')
    expect(workflowInputCommands({ seed: initial })).toEqual({})

    fireEvent.change(input, { target: { value: '"auto"' } })
    const draft = onChange.mock.calls[0][1] as WorkflowInputDraft
    expect(workflowInputErrors([spec], { seed: draft })).toEqual({})
    expect(workflowInputCommands({ seed: draft }).seed.source).toEqual({
      case: 'newValue',
      value: expect.objectContaining({ kind: { case: 'stringValue', value: 'auto' } }),
    })
  })

  it('shows a string union default as JSON and accepts an exact integer override', () => {
    const spec = integerInput({
      required: false,
      default: 'auto',
      json_schema: { anyOf: [{ type: 'integer' }, { type: 'string' }] },
    })
    const { onChange } = renderForm([spec], { seed: seedWorkflowInputDraft(spec) })
    const input = screen.getByPlaceholderText('JSON value')
    expect(input).toHaveValue('"auto"')

    fireEvent.change(input, { target: { value: '9007199254740993123456789' } })
    const draft = onChange.mock.calls[0][1] as WorkflowInputDraft
    expect(workflowInputErrors([spec], { seed: draft })).toEqual({})
    expect(workflowInputCommands({ seed: draft }).seed.source).toEqual({
      case: 'newValue',
      value: expect.objectContaining({
        kind: { case: 'integerDecimal', value: '9007199254740993123456789' },
      }),
    })
  })

  it('renders a toggle from a boolean schema and emits a typed value', () => {
    const { onChange } = renderForm([{
      name: 'flag',
      type: 'control_value',
      required: false,
      json_schema: { type: 'boolean' },
    }])
    fireEvent.click(screen.getByRole('switch'))
    expect(onChange).toHaveBeenCalledWith('flag', expect.objectContaining({
      dirty: true,
      input: expect.objectContaining({
        source: {
          case: 'newValue',
          value: expect.objectContaining({ kind: { case: 'boolValue', value: true } }),
        },
      }),
    }))
  })

  it('preserves an explicit empty string as a present value', () => {
    const spec: WorkflowInputSpec = {
      name: 'label',
      type: 'control_value',
      required: false,
      default: 'candidate',
      json_schema: { type: 'string' },
    }
    const { onChange } = renderForm([spec], { label: seedWorkflowInputDraft(spec) })
    const input = screen.getByPlaceholderText('text')
    expect(input).toHaveValue('candidate')
    fireEvent.change(input, { target: { value: '' } })
    expect(onChange).toHaveBeenCalledWith('label', expect.objectContaining({
      dirty: true,
      text: '',
      input: expect.objectContaining({
        source: {
          case: 'newValue',
          value: expect.objectContaining({ kind: { case: 'stringValue', value: '' } }),
        },
      }),
    }))
  })

  it('uses JSON for an optional Literal whose enum branch omits null', () => {
    const spec: WorkflowInputSpec = {
      name: 'mode',
      type: 'control_value',
      required: false,
      json_schema: {
        anyOf: [
          { type: 'string', enum: ['fast', 'slow'] },
          { type: 'null' },
        ],
      },
    }
    renderForm([spec])
    expect(screen.getByPlaceholderText('JSON value')).toBeInTheDocument()
  })

  it('renders a select when the enum itself explicitly includes null', () => {
    const spec: WorkflowInputSpec = {
      name: 'mode',
      type: 'control_value',
      required: false,
      json_schema: {
        type: ['string', 'null'],
        enum: ['fast', 'slow', null],
      },
    }
    const { onChange } = renderForm([spec])
    const option = screen.getByRole('option', { name: 'null' })
    fireEvent.change(screen.getByRole('combobox'), {
      target: { value: option.getAttribute('value') },
    })
    expect(onChange).toHaveBeenCalledWith('mode', expect.objectContaining({
      input: expect.objectContaining({
        source: {
          case: 'newValue',
          value: expect.objectContaining({
            kind: expect.objectContaining({ case: 'nullValue' }),
          }),
        },
      }),
    }))
  })

  it('resets touched state and visible JSON text when the workflow changes', () => {
    const onChange = vi.fn()
    const inputs = [{
      name: 'params',
      type: 'control_value',
      required: true,
      json_schema: { type: 'object' },
    }] satisfies WorkflowInputSpec[]
    const { rerender } = render(
      <WorkflowInputsForm
        workflowResetKey="workflow-a"
        inputs={inputs}
        values={{ params: jsonWorkflowInputDraft('{"foo":1}') }}
        errors={{ params: 'Required' }}
        onChange={onChange}
      />,
    )

    const input = screen.getByPlaceholderText('JSON value')
    fireEvent.blur(input)
    expect(input).toHaveClass('border-error/50')
    expect(input).toHaveValue('{"foo":1}')

    rerender(
      <WorkflowInputsForm
        workflowResetKey="workflow-b"
        inputs={inputs}
        values={{ params: jsonWorkflowInputDraft('{"bar":2}') }}
        errors={{ params: 'Required' }}
        onChange={onChange}
      />,
    )

    const updatedInput = screen.getByPlaceholderText('JSON value')
    expect(updatedInput).not.toHaveClass('border-error/50')
    expect(updatedInput).toHaveValue('{"bar":2}')
  })
})

describe('WorkflowOutputsSummary', () => {
  it('renders declared output names without editable controls', () => {
    render(<WorkflowOutputsSummary outputs={['fitness', 'summary_artifact']} />)

    expect(screen.getByRole('heading', { name: 'Outputs' })).toBeInTheDocument()
    expect(screen.getByText('fitness')).toBeInTheDocument()
    expect(screen.getByText('summary_artifact')).toBeInTheDocument()
    expect(screen.queryByRole('textbox')).not.toBeInTheDocument()
  })

  it('renders nothing when there are no declared outputs', () => {
    const { container } = render(<WorkflowOutputsSummary outputs={[]} />)
    expect(container.firstChild).toBeNull()
  })
})
