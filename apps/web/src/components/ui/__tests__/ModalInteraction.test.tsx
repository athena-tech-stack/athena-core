import { StrictMode, useState } from 'react'
import { act, fireEvent, render, screen, within } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { afterEach, describe, expect, it, vi } from 'vitest'
import StandardDialog from '../StandardDialog'
import DialogSelect from '../DialogSelect'
import DialogMultiSelect from '../DialogMultiSelect'
import InspectorDialogShell from '@/components/inspectors/InspectorDialogShell'
import { BranchPicker } from '@/components/git/BranchPicker'
import { WEB_MODAL_EXIT_DURATION_MS } from '../useModalPresence'

const options = [
  { value: 'one', label: 'One' },
  { value: 'disabled', label: 'Disabled', disabled: true },
  { value: 'two', label: 'Two' },
  { value: 'three', label: 'Three' },
]

function Form({ immediate = false }: { immediate?: boolean }) {
  const [open, setOpen] = useState(false)
  const [nested, setNested] = useState(false)
  const [value, setValue] = useState('one')
  const [values, setValues] = useState<string[]>([])
  const [branchOpen, setBranchOpen] = useState(false)
  return <>
    <button onClick={() => setOpen(true)}>Open form</button>
    <button>Background</button>
    {(!immediate || open) && <StandardDialog open={open} title="Form" onClose={() => setOpen(false)} footer={<button>Save</button>}>
      <input aria-label="Draft" autoFocus defaultValue="Unsaved" />
      <DialogSelect id="single" value={value} options={options} onChange={setValue} />
      <DialogMultiSelect id="multi" values={values} options={options} onChange={setValues} />
      <BranchPicker workspaceName="Repo" selectedBranch="main" branches={[{ name: 'main', heads: [{ source: 'published', commit_sha: 'abc' }] }]}
        isOpen={branchOpen} onToggle={() => setBranchOpen(!branchOpen)} onDismiss={() => setBranchOpen(false)} onSelect={() => setBranchOpen(false)} />
      <button onClick={() => setNested(true)}>Add repository</button>
      <div style={{ display: 'none' }}><button>Hidden action</button></div>
      {nested && <StandardDialog title="Repository" onClose={() => setNested(false)}>
        <input aria-label="Repository name" autoFocus />
      </StandardDialog>}
    </StandardDialog>}
  </>
}

afterEach(() => vi.useRealTimers())

describe('modal and owned popup interaction', () => {
  it('leaves a page selector in ordinary forward/backward Tab order', async () => {
    const user = userEvent.setup()
    render(<><button>Before</button><DialogSelect value="one" options={options} onChange={vi.fn()} /><button>After</button></>)
    await user.click(screen.getByRole('button', { name: 'One' }))
    await user.tab()
    expect(screen.getByRole('button', { name: 'After' })).toHaveFocus()
    await user.click(screen.getByRole('button', { name: 'One' }))
    await user.tab({ shift: true })
    expect(screen.getByRole('button', { name: 'Before' })).toHaveFocus()
  })
  it.each([false, true])('captures the opener before autofocus and restores it (immediate=%s)', async (immediate) => {
    const user = userEvent.setup()
    render(<StrictMode><Form immediate={immediate} /></StrictMode>)
    const opener = screen.getByRole('button', { name: 'Open form' })
    await user.click(opener)
    expect(screen.getByRole('textbox', { name: 'Draft' })).toHaveFocus()
    expect(opener.closest('[inert]')).not.toBeNull()
    vi.useFakeTimers()
    fireEvent.keyDown(document, { key: 'Escape' })
    if (!immediate) {
      expect(opener).not.toHaveFocus()
      act(() => vi.advanceTimersByTime(WEB_MODAL_EXIT_DURATION_MS))
    }
    expect(opener).toHaveFocus()
    expect(opener.closest('[inert]')).toBeNull()
  })

  it('wraps Tab, skips disabled controls and contains attempted background focus', async () => {
    const user = userEvent.setup()
    render(<Form />)
    const background = screen.getByRole('button', { name: 'Background' })
    await user.click(screen.getByText('Open form'))
    screen.getByRole('button', { name: 'Save' }).focus()
    await user.tab()
    expect(screen.getByRole('button', { name: 'Close dialog' })).toHaveFocus()
    await user.tab({ shift: true })
    expect(screen.getByRole('button', { name: 'Save' })).toHaveFocus()
    background.focus()
    expect(screen.getByRole('button', { name: 'Save' })).toHaveFocus()
    screen.getByRole('button', { name: 'Save' }).setAttribute('disabled', '')
    screen.getByRole('button', { name: 'Close dialog' }).focus()
    await user.tab({ shift: true })
    expect(screen.getByRole('button', { name: 'Add repository' })).toHaveFocus()
  })

  it('restores the nested opener and only traps the topmost dialog', async () => {
    const user = userEvent.setup()
    render(<Form />)
    await user.click(screen.getByText('Open form'))
    const opener = screen.getByRole('button', { name: 'Add repository' })
    await user.click(opener)
    expect(screen.getByRole('textbox', { name: 'Repository name' })).toHaveFocus()
    await user.tab()
    expect(within(screen.getByRole('dialog', { name: 'Repository' })).getByRole('button', { name: 'Close dialog' })).toHaveFocus()
    await user.keyboard('{Escape}')
    expect(screen.queryByRole('dialog', { name: 'Repository' })).not.toBeInTheDocument()
    expect(opener).toHaveFocus()
    expect(screen.getByRole('textbox', { name: 'Draft' })).toHaveValue('Unsaved')
  })

  it('owns portal arrows, selection, focus return and first Escape without losing the form', async () => {
    const user = userEvent.setup()
    render(<Form />)
    await user.click(screen.getByText('Open form'))
    const trigger = screen.getByRole('button', { name: 'One' })
    trigger.focus()
    await user.keyboard('{ArrowDown}')
    const listbox = screen.getByRole('listbox')
    expect(listbox.closest('[inert]')).toBeNull()
    expect(screen.getByRole('option', { name: 'One' })).toHaveFocus()
    await user.keyboard('{ArrowDown}')
    expect(screen.getByRole('option', { name: 'Two' })).toHaveFocus()
    await user.keyboard('{Enter}')
    expect(screen.queryByRole('listbox')).not.toBeInTheDocument()
    expect(trigger).toHaveFocus()
    expect(trigger).toHaveTextContent('Two')
    await user.keyboard('{Enter}{ArrowDown}{Escape}')
    expect(screen.queryByRole('listbox')).not.toBeInTheDocument()
    expect(trigger).toHaveFocus()
    expect(screen.getByRole('textbox', { name: 'Draft' })).toHaveValue('Unsaved')
    await user.keyboard('{Escape}')
    expect(screen.getByRole('dialog')).toHaveAttribute('data-state', 'closed')
  })

  it('keeps multiselect open, supports wrapping and leaves on Tab in trigger order', async () => {
    const user = userEvent.setup()
    render(<Form />)
    await user.click(screen.getByText('Open form'))
    const trigger = screen.getByRole('button', { name: 'Select options' })
    await user.click(trigger)
    await user.keyboard('{ArrowUp}')
    expect(screen.getByRole('option', { name: 'Three' })).toHaveFocus()
    await user.keyboard('{Enter}{Home}{Enter}')
    expect(screen.getByRole('option', { name: 'Three' })).toHaveAttribute('aria-selected', 'true')
    expect(screen.getByRole('option', { name: 'One' })).toHaveAttribute('aria-selected', 'true')
    await user.tab()
    expect(screen.queryByRole('listbox')).not.toBeInTheDocument()
    expect(screen.getByRole('button', { name: 'Branch for Repo' })).toHaveFocus()
    await user.click(trigger)
    await user.tab({ shift: true })
    expect(screen.getByRole('button', { name: 'One' })).toHaveFocus()
  })

  it('dismisses outside, hands ownership to another popup, and gives branches first Escape', async () => {
    const user = userEvent.setup()
    render(<Form />)
    await user.click(screen.getByText('Open form'))
    await user.click(screen.getByRole('button', { name: 'One' }))
    await user.click(screen.getByRole('button', { name: 'Select options' }))
    expect(screen.getAllByRole('listbox')).toHaveLength(1)
    expect(screen.getByRole('listbox')).toHaveAttribute('aria-multiselectable', 'true')
    await user.click(screen.getByRole('textbox', { name: 'Draft' }))
    expect(screen.queryByRole('listbox')).not.toBeInTheDocument()
    const branch = screen.getByRole('button', { name: 'Branch for Repo' })
    await user.click(branch)
    await user.keyboard('{Escape}')
    expect(branch).toHaveFocus()
    expect(screen.getByRole('dialog')).toHaveAttribute('data-state', 'open')
    await user.click(branch)
    await user.keyboard('{Enter}')
    expect(screen.queryByRole('listbox')).not.toBeInTheDocument()
    expect(branch).toHaveFocus()
  })

  it('tolerates a removed opener and restores preexisting background inertness', async () => {
    const user = userEvent.setup()
    const existing = document.createElement('div')
    existing.setAttribute('inert', '')
    document.body.append(existing)
    const view = render(<Form immediate />)
    const opener = screen.getByText('Open form')
    await user.click(opener)
    opener.remove()
    await user.keyboard('{Escape}')
    expect(screen.queryByRole('dialog')).not.toBeInTheDocument()
    expect(existing).toHaveAttribute('inert')
    // Restore the React-owned element before unmounting the test tree.
    view.container.prepend(opener)
    existing.remove()
  })

  it('keeps standalone inspector navigation ordinary and overlay Escape minimizes', async () => {
    const user = userEvent.setup()
    const minimize = vi.fn()
    const view = render(<><button>Header link</button><InspectorDialogShell modal={false} showBackdrop={false} title="Page" onClose={minimize}>
      <button>Inspector control</button>
    </InspectorDialogShell></>)
    const header = screen.getByRole('button', { name: 'Header link' })
    header.focus()
    expect(header).toHaveFocus()
    expect(header.closest('[inert]')).toBeNull()
    expect(screen.getByRole('region', { name: 'Page' })).not.toHaveAttribute('aria-modal')
    await user.keyboard('{Escape}')
    expect(minimize).not.toHaveBeenCalled()
    view.rerender(<InspectorDialogShell title="Overlay" onClose={vi.fn()} onEscapeKeyDown={(event) => { event.preventDefault(); minimize() }}>
      <button>Inspector control</button>
    </InspectorDialogShell>)
    await user.keyboard('{Escape}')
    expect(minimize).toHaveBeenCalledTimes(1)
  })
})
