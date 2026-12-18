import { type ComponentProps, useState } from 'react'
import { afterEach, describe, expect, it, vi } from 'vitest'
import { act, fireEvent, render, screen } from '@testing-library/react'
import userEvent from '@testing-library/user-event'

import InspectorDialogShell from '../InspectorDialogShell'
import { WEB_MODAL_EXIT_DURATION_MS } from '@/components/ui/useModalPresence'

function renderShell(overrides: Partial<ComponentProps<typeof InspectorDialogShell>> = {}) {
  const onClose = vi.fn()

  render(
    <InspectorDialogShell
      title="Inspector title"
      description="Inspector description"
      icon={<span aria-hidden="true">i</span>}
      onClose={onClose}
      {...overrides}
    >
      <div>Inspector body</div>
    </InspectorDialogShell>,
  )

  return { onClose }
}

function StatefulShell({ onExited }: { onExited?: () => void }) {
  const [open, setOpen] = useState(false)

  return (
    <>
      <button type="button" onClick={() => setOpen(true)}>
        Open inspector
      </button>
      <InspectorDialogShell
        open={open}
        title="Inspector title"
        description="Inspector description"
        icon={<span aria-hidden="true">i</span>}
        onClose={() => setOpen(false)}
        onExited={onExited}
      >
        <div>Inspector body</div>
      </InspectorDialogShell>
    </>
  )
}

describe('InspectorDialogShell', () => {
  afterEach(() => {
    vi.useRealTimers()
  })

  it('renders an accessible inspector dialog with shared header wiring', () => {
    renderShell({ meta: <span>v1.2.3</span> })

    const dialog = screen.getByRole('dialog', { name: 'Inspector title' })

    expect(dialog).toHaveAttribute('aria-modal', 'true')
    expect(dialog).toHaveAttribute('aria-describedby')
    expect(screen.getByText('Inspector description')).toBeInTheDocument()
    expect(screen.getByText('Inspector body')).toBeInTheDocument()
    expect(screen.getByText('v1.2.3')).toBeInTheDocument()
  })

  it('closes from backdrop clicks and Escape by default', async () => {
    const user = userEvent.setup()
    const { onClose } = renderShell()
    const dialog = screen.getByRole('dialog', { name: 'Inspector title' })

    await user.click(dialog.parentElement!)
    await user.keyboard('{Escape}')

    expect(onClose).toHaveBeenCalledTimes(2)
  })

  it('supports stacked mode without a backdrop wrapper', () => {
    renderShell({
      mode: 'stacked',
      showBackdrop: false,
      surfaceStyle: {
        top: '10px',
        left: '12px',
        right: '14px',
        bottom: '16px',
      },
    })

    const dialog = screen.getByRole('dialog', { name: 'Inspector title' })

    expect(dialog).toHaveStyle({
      top: '10px',
      left: '12px',
      right: '14px',
      bottom: '16px',
    })
    expect(dialog.parentElement).not.toHaveClass('modal-backdrop-enter')
    expect(dialog.parentElement).not.toHaveClass('modal-backdrop-exit')
  })

  it('lets fullscreen insets determine width while centered dialogs remain full width', () => {
    const { unmount } = render(
      <InspectorDialogShell
        title="Fullscreen inspector"
        mode="fullscreen"
        onClose={vi.fn()}
      >
        <div>Fullscreen body</div>
      </InspectorDialogShell>,
    )

    const fullscreenDialog = screen.getByRole('dialog', { name: 'Fullscreen inspector' })
    expect(fullscreenDialog).toHaveClass('fixed', 'inset-4')
    expect(fullscreenDialog).not.toHaveClass('w-full')

    unmount()
    renderShell({ mode: 'centered' })
    expect(screen.getByRole('dialog', { name: 'Inspector title' })).toHaveClass('w-full')
  })

  it('supports a controls-only header while preserving dialog labeling', () => {
    renderShell({
      headerMode: 'controls-only',
      meta: <span>v1.2.3</span>,
      actions: <button type="button">Extra action</button>,
    })

    const dialog = screen.getByRole('dialog', { name: 'Inspector title' })

    expect(dialog).toHaveAttribute('aria-modal', 'true')
    expect(dialog).toHaveAttribute('aria-describedby')
    expect(screen.getByRole('button', { name: 'Extra action' })).toBeInTheDocument()
    expect(screen.getByRole('button', { name: 'Close dialog' })).toBeInTheDocument()
    expect(screen.getByText('Inspector body')).toBeInTheDocument()
    expect(screen.queryByText('v1.2.3')).not.toBeInTheDocument()
  })

  it('can hide the close button while preserving custom actions', () => {
    renderShell({
      showCloseButton: false,
      actions: <button type="button">Minimize</button>,
    })

    expect(screen.getByRole('dialog', { name: 'Inspector title' })).toBeInTheDocument()
    expect(screen.getByRole('button', { name: 'Minimize' })).toBeInTheDocument()
    expect(screen.queryByRole('button', { name: 'Close dialog' })).not.toBeInTheDocument()
  })

  it('keeps the dialog mounted during close and restores focus after exit', () => {
    render(<StatefulShell />)

    const trigger = screen.getByRole('button', { name: 'Open inspector' })
    trigger.focus()
    expect(trigger).toHaveFocus()

    fireEvent.click(trigger)

    const dialog = screen.getByRole('dialog', { name: 'Inspector title' })
    dialog.focus()
    expect(dialog).toHaveFocus()

    vi.useFakeTimers()
    fireEvent.keyDown(document, { key: 'Escape' })

    expect(screen.getByRole('dialog', { name: 'Inspector title' })).toHaveAttribute('data-state', 'closed')

    act(() => {
      vi.advanceTimersByTime(WEB_MODAL_EXIT_DURATION_MS)
    })

    expect(screen.queryByRole('dialog', { name: 'Inspector title' })).not.toBeInTheDocument()
    expect(trigger).toHaveFocus()
  })
})
