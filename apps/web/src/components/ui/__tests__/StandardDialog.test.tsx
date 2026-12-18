import { type ComponentProps, useState } from 'react'
import { afterEach, describe, expect, it, vi } from 'vitest'
import { act, fireEvent, render, screen } from '@testing-library/react'
import userEvent from '@testing-library/user-event'

import StandardDialog from '../StandardDialog'
import { WEB_MODAL_EXIT_DURATION_MS } from '../useModalPresence'

function renderDialog(overrides: Partial<ComponentProps<typeof StandardDialog>> = {}) {
  const onClose = vi.fn()

  const result = render(
    <StandardDialog
      title="Dialog title"
      description="Dialog description"
      icon={<span aria-hidden="true">i</span>}
      onClose={onClose}
      {...overrides}
    >
      <div>Dialog body</div>
    </StandardDialog>,
  )

  return { onClose, ...result }
}

function StatefulDialog({ onExited }: { onExited?: () => void }) {
  const [open, setOpen] = useState(false)

  return (
    <>
      <button type="button" onClick={() => setOpen(true)}>
        Open dialog
      </button>
      <StandardDialog
        open={open}
        title="Dialog title"
        description="Dialog description"
        icon={<span aria-hidden="true">i</span>}
        onClose={() => setOpen(false)}
        onExited={onExited}
      >
        <div>Dialog body</div>
      </StandardDialog>
    </>
  )
}

describe('StandardDialog', () => {
  afterEach(() => {
    vi.useRealTimers()
  })

  it('renders an accessible dialog with the shared heading and description wiring', () => {
    renderDialog()

    const dialog = screen.getByRole('dialog', { name: 'Dialog title' })

    expect(dialog).toHaveAttribute('aria-modal', 'true')
    expect(dialog).toHaveAttribute('aria-describedby')
    expect(screen.getByText('Dialog description')).toBeInTheDocument()
    expect(screen.getByText('Dialog body')).toBeInTheDocument()
  })

  it('renders the backdrop and dialog through a body portal', () => {
    const { container } = renderDialog()

    const dialog = screen.getByRole('dialog', { name: 'Dialog title' })

    expect(container).not.toContainElement(dialog)
    expect(document.body).toContainElement(dialog)
    expect(dialog.parentElement).toHaveClass('modal-backdrop-enter')
  })

  it('closes from the close button', async () => {
    const user = userEvent.setup()
    const { onClose } = renderDialog()

    await user.click(screen.getByRole('button', { name: 'Close dialog' }))

    expect(onClose).toHaveBeenCalledTimes(1)
  })

  it('closes from backdrop clicks', async () => {
    const user = userEvent.setup()
    const { onClose } = renderDialog()
    const dialog = screen.getByRole('dialog', { name: 'Dialog title' })
    const backdrop = dialog.parentElement

    expect(backdrop).not.toBeNull()

    await user.click(backdrop!)

    expect(onClose).toHaveBeenCalledTimes(1)
  })

  it('closes on Escape by default', async () => {
    const user = userEvent.setup()
    const { onClose } = renderDialog()

    await user.keyboard('{Escape}')

    expect(onClose).toHaveBeenCalledTimes(1)
  })

  it('consumes Escape before global handlers can close lower-priority surfaces', async () => {
    const user = userEvent.setup()
    const downstreamKeyHandler = vi.fn()
    window.addEventListener('keydown', downstreamKeyHandler)

    try {
      renderDialog()

      await user.keyboard('{Escape}')

      expect(downstreamKeyHandler).not.toHaveBeenCalled()
    } finally {
      window.removeEventListener('keydown', downstreamKeyHandler)
    }
  })

  it('routes Escape to the newest mounted dialog', async () => {
    const user = userEvent.setup()
    const firstClose = vi.fn()
    const secondClose = vi.fn()

    render(
      <>
        <StandardDialog open title="First dialog" onClose={firstClose}>
          First body
        </StandardDialog>
        <StandardDialog open title="Second dialog" onClose={secondClose}>
          Second body
        </StandardDialog>
      </>,
    )

    await user.keyboard('{Escape}')

    expect(firstClose).not.toHaveBeenCalled()
    expect(secondClose).toHaveBeenCalledTimes(1)
  })

  it('respects custom Escape interception', async () => {
    const user = userEvent.setup()
    const onEscapeKeyDown = vi.fn((event: KeyboardEvent) => {
      event.preventDefault()
    })
    const { onClose } = renderDialog({ onEscapeKeyDown })

    await user.keyboard('{Escape}')

    expect(onEscapeKeyDown).toHaveBeenCalledTimes(1)
    expect(onClose).not.toHaveBeenCalled()
  })

  it('keeps the dialog mounted during close, exposes the closed state, and fires onExited once', () => {
    vi.useFakeTimers()
    const onClose = vi.fn()
    const onExited = vi.fn()
    const { rerender } = render(
      <StandardDialog
        open
        title="Dialog title"
        description="Dialog description"
        icon={<span aria-hidden="true">i</span>}
        onClose={onClose}
        onExited={onExited}
      >
        <div>Dialog body</div>
      </StandardDialog>,
    )

    expect(screen.getByRole('dialog', { name: 'Dialog title' })).toHaveAttribute('data-state', 'open')

    rerender(
      <StandardDialog
        open={false}
        title="Dialog title"
        description="Dialog description"
        icon={<span aria-hidden="true">i</span>}
        onClose={onClose}
        onExited={onExited}
      >
        <div>Dialog body</div>
      </StandardDialog>,
    )

    expect(screen.getByRole('dialog', { name: 'Dialog title' })).toHaveAttribute('data-state', 'closed')
    expect(onExited).not.toHaveBeenCalled()

    act(() => {
      vi.advanceTimersByTime(WEB_MODAL_EXIT_DURATION_MS - 1)
    })

    expect(screen.getByRole('dialog', { name: 'Dialog title' })).toBeInTheDocument()

    act(() => {
      vi.advanceTimersByTime(1)
    })

    expect(screen.queryByRole('dialog', { name: 'Dialog title' })).not.toBeInTheDocument()
    expect(onExited).toHaveBeenCalledTimes(1)
  })

  it('restores focus after the exit animation completes', () => {
    render(<StatefulDialog />)

    const trigger = screen.getByRole('button', { name: 'Open dialog' })
    trigger.focus()
    expect(trigger).toHaveFocus()

    fireEvent.click(trigger)

    const dialog = screen.getByRole('dialog', { name: 'Dialog title' })
    dialog.focus()
    expect(dialog).toHaveFocus()

    vi.useFakeTimers()
    fireEvent.keyDown(document, { key: 'Escape' })

    expect(screen.getByRole('dialog', { name: 'Dialog title' })).toHaveAttribute('data-state', 'closed')

    act(() => {
      vi.advanceTimersByTime(WEB_MODAL_EXIT_DURATION_MS)
    })

    expect(screen.queryByRole('dialog', { name: 'Dialog title' })).not.toBeInTheDocument()
    expect(trigger).toHaveFocus()
  })
})
