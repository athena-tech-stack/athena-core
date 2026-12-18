import { fireEvent, render, screen } from '@testing-library/react'
import { describe, expect, it, vi } from 'vitest'

import { RunPreparationDialog } from '../LabPageDialogs'

describe('RunPreparationDialog', () => {
  it('renders an inline error before run profile and inputs without a warning banner', () => {
    const onUploadCodeBundleChange = vi.fn()
    render(
      <RunPreparationDialog
        error="The selected image has no published version."
        status="idle"
        actionLabel="Run"
        busyLabel={null}
        ready={true}
        uploadCodeBundle={false}
        onUploadCodeBundleChange={onUploadCodeBundleChange}
        runProfilePicker={<div>Run profile picker</div>}
        workflowInterface={<div>Workflow interface</div>}
        onCloseIdle={vi.fn()}
        onExited={vi.fn()}
        onCancel={vi.fn()}
        onPrepare={vi.fn()}
      />,
    )

    const error = screen.getByText('The selected image has no published version.')
    const profileLabel = screen.getByRole('heading', { name: 'Run profile' })
    const workflowInterface = screen.getByText('Workflow interface')
    const dialog = screen.getByRole('dialog', { name: 'Prepare Run' })
    const upload = screen.getByRole('checkbox', { name: 'Upload a code bundle for this commit' })
    expect(upload).not.toBeChecked()
    fireEvent.click(upload)
    expect(onUploadCodeBundleChange).toHaveBeenCalledWith(true)

    expect(dialog).toHaveClass('h-[56vh]', 'min-h-[24rem]')
    expect(profileLabel).toHaveClass(
      'text-base',
      'font-semibold',
      'uppercase',
      'tracking-wider',
      'text-fg-subtle',
    )
    expect(
      error.compareDocumentPosition(profileLabel) & Node.DOCUMENT_POSITION_FOLLOWING,
    ).toBeTruthy()
    expect(
      profileLabel.compareDocumentPosition(workflowInterface) & Node.DOCUMENT_POSITION_FOLLOWING,
    ).toBeTruthy()
    expect(screen.getByRole('button', { name: 'Cancel' })).toHaveClass('btn-ghost')
    expect(screen.getByRole('button', { name: 'Cancel' })).not.toHaveClass('btn-secondary')
    expect(screen.queryByRole('alert')).not.toBeInTheDocument()
  })
})
