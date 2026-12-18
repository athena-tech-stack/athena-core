import { useState } from 'react'
import { fireEvent, render, screen } from '@testing-library/react'
import { describe, expect, it, vi } from 'vitest'
import { LabTabPanel } from '../LabTabPanel'
import StandardDialog from '@/components/ui/StandardDialog'

function StatefulContent() {
  const [value, setValue] = useState('')
  return <><input aria-label="Draft" value={value} onChange={e => setValue(e.target.value)} /><iframe title="Inspector" /></>
}

describe('LabTabPanel', () => {
  it('mounts on demand and preserves DOM, draft, iframe and scroll through tab switches', () => {
    const panel = (active: boolean, identity = 'lab/session') => (
      <LabTabPanel active={active} identity={identity} scroll><StatefulContent /></LabTabPanel>
    )
    const view = render(panel(false))
    expect(screen.queryByTitle('Inspector')).toBeNull()
    view.rerender(panel(true))
    const frame = screen.getByTitle('Inspector') as HTMLIFrameElement
    const browsingContext = frame.contentWindow
    const input = screen.getByRole('textbox')
    const scroller = input.parentElement!
    fireEvent.change(input, { target: { value: 'unsaved draft' } })
    scroller.scrollTop = 240
    view.rerender(panel(false))
    expect(input).not.toBeVisible()
    view.rerender(panel(true))
    expect(screen.getByRole('textbox')).toBe(input)
    expect(input).toHaveValue('unsaved draft')
    expect(screen.getByTitle('Inspector')).toBe(frame)
    expect(frame.contentWindow).toBe(browsingContext)
    expect(scroller.scrollTop).toBe(240)
    view.rerender(panel(false, 'lab/other-session'))
    expect(screen.queryByTitle('Inspector')).toBeNull()
    view.rerender(panel(true, 'lab/other-session'))
    expect(screen.getByRole('textbox')).toHaveValue('')
    expect(screen.getByTitle('Inspector')).not.toBe(frame)
  })

  it('suspends portal dialogs without closing them or discarding their drafts', () => {
    const close = vi.fn()
    const exited = vi.fn()
    const panel = (active: boolean) => (
      <LabTabPanel active={active} identity="lab">
        <StandardDialog open title="Edit" onClose={close} onExited={exited}>
          <StatefulContent />
        </StandardDialog>
      </LabTabPanel>
    )
    const view = render(panel(true))
    const draft = screen.getByRole('textbox')
    fireEvent.change(draft, { target: { value: 'draft' } })
    expect(document.body.style.overflow).toBe('hidden')
    view.rerender(panel(false))
    expect(screen.queryByRole('dialog')).toBeNull()
    expect(document.body.style.overflow).not.toBe('hidden')
    fireEvent.keyDown(document, { key: 'Escape' })
    expect(close).not.toHaveBeenCalled()
    expect(exited).not.toHaveBeenCalled()
    view.rerender(panel(true))
    expect(screen.getByRole('textbox')).toBe(draft)
    expect(draft).toHaveValue('draft')
  })
})
