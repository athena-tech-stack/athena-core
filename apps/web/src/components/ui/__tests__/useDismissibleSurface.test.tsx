import { StrictMode, useRef, useState } from 'react'
import { act, fireEvent, render, screen } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { describe, expect, it, vi } from 'vitest'
import { SurfaceActivityProvider } from '@/context/SurfaceActivityContext'
import StandardDialog from '../StandardDialog'
import DialogSelect from '../DialogSelect'
import { useDismissibleSurface } from '../useDismissibleSurface'

function Surface({ name, onClose, activationKey }: { name: string; onClose: () => void; activationKey?: number }) {
  const surface = useRef<HTMLDivElement>(null)
  const [open, setOpen] = useState(false)
  const [dialog, setDialog] = useState(false)
  useDismissibleSurface({ surface, enabled: open, activationKey, onDismiss: () => { setOpen(false); onClose() } })
  return <>
    <button onClick={() => setOpen(true)}>Open {name}</button>
    {open && <div ref={surface} role="region" aria-label={name}>
      <span>{name} content</span>
      <button>{name} action</button>
      <input aria-label={`${name} draft`} onKeyDown={event => { if (event.key === 'Escape') event.preventDefault() }} />
      <DialogSelect value="one" options={[{ value: 'one', label: 'One' }]} onChange={() => {}} />
      <button onClick={() => setDialog(true)}>Edit {name}</button>
      {dialog && <StandardDialog title="Edit" onClose={() => setDialog(false)}><input aria-label="Editor" /></StandardDialog>}
    </div>}
  </>
}

function setup() {
  const chat = vi.fn()
  const memory = vi.fn()
  const view = (active = true, activationKey = 0) => <StrictMode>
    <Surface name="Chat" onClose={chat} />
    <SurfaceActivityProvider active={active}><Surface name="Memory" onClose={memory} activationKey={activationKey} /></SurfaceActivityProvider>
  </StrictMode>
  return { ...render(view()), view, chat, memory, user: userEvent.setup() }
}

describe('non-modal Escape ownership', () => {
  it('closes only the last opened surface, then the remaining one, without draining on key repeat', async () => {
    const { user, chat, memory } = setup()
    await user.click(screen.getByText('Open Chat'))
    await user.click(screen.getByText('Open Memory'))
    await user.keyboard('{Escape}')
    expect(memory).toHaveBeenCalledOnce()
    expect(chat).not.toHaveBeenCalled()
    expect(screen.getByRole('region', { name: 'Chat' })).toBeVisible()
    fireEvent.keyDown(window, { key: 'Escape', repeat: true })
    expect(chat).not.toHaveBeenCalled()
    await user.keyboard('{Escape}')
    expect(chat).toHaveBeenCalledOnce()
  })

  it.each(['pointer', 'focus', 'wheel'])('uses the last %s interaction instead of mount order', async interaction => {
    const { user, chat, memory } = setup()
    await user.click(screen.getByText('Open Chat'))
    await user.click(screen.getByText('Open Memory'))
    if (interaction === 'pointer') await user.click(screen.getByText('Chat content'))
    else if (interaction === 'focus') act(() => screen.getByText('Chat action').focus())
    else fireEvent.wheel(screen.getByText('Chat content'))
    await user.keyboard('{Escape}')
    expect(chat).toHaveBeenCalledOnce()
    expect(memory).not.toHaveBeenCalled()
    expect(screen.getByRole('region', { name: 'Memory' })).toBeVisible()
  })

  it('does not reorder on rerender and honors explicit programmatic activation', async () => {
    const { user, view, rerender, chat, memory } = setup()
    await user.click(screen.getByText('Open Chat'))
    await user.click(screen.getByText('Open Memory'))
    await user.click(screen.getByText('Chat content'))
    rerender(view())
    await user.keyboard('{Escape}')
    expect(chat).toHaveBeenCalledOnce()
    expect(memory).not.toHaveBeenCalled()
    await user.click(screen.getByText('Open Chat'))
    rerender(view(true, 1))
    await user.keyboard('{Escape}')
    expect(memory).toHaveBeenCalledOnce()
    expect(chat).toHaveBeenCalledOnce()
  })

  it('suspends hidden surfaces and removes their handlers on unmount', async () => {
    const { user, view, rerender, unmount, chat, memory } = setup()
    await user.click(screen.getByText('Open Chat'))
    await user.click(screen.getByText('Open Memory'))
    rerender(view(false))
    await user.keyboard('{Escape}')
    expect(chat).toHaveBeenCalledOnce()
    expect(memory).not.toHaveBeenCalled()
    rerender(view(true))
    unmount()
    fireEvent.keyDown(window, { key: 'Escape' })
    expect(memory).not.toHaveBeenCalled()
  })

  it('lets a focused control, popup, and modal consume Escape before either panel', async () => {
    const { user, chat, memory } = setup()
    await user.click(screen.getByText('Open Chat'))
    await user.click(screen.getByText('Open Memory'))
    await user.click(screen.getByRole('textbox', { name: 'Memory draft' }))
    await user.keyboard('{Escape}')
    expect(memory).not.toHaveBeenCalled()
    await user.click(screen.getAllByRole('button', { name: 'One' })[1])
    await user.keyboard('{Escape}')
    expect(screen.queryByRole('listbox')).toBeNull()
    expect(memory).not.toHaveBeenCalled()
    await user.click(screen.getByText('Edit Memory'))
    await user.keyboard('{Escape}')
    expect(screen.queryByRole('dialog')).toBeNull()
    expect(chat).not.toHaveBeenCalled()
    expect(memory).not.toHaveBeenCalled()
    await user.keyboard('{Escape}')
    expect(memory).toHaveBeenCalledOnce()
  })
})
