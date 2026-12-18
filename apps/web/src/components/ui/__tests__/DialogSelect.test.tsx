import { SurfaceActivityProvider } from '@/context/SurfaceActivityContext'
import { fireEvent, render, screen } from '@testing-library/react'
import { describe, expect, it, vi } from 'vitest'

import DialogSelect from '../DialogSelect'

describe('DialogSelect', () => {
  it('removes its portal and keyboard registration while the parent surface is inactive', () => {
    const onChange = vi.fn()
    const content = (active: boolean) => (
      <SurfaceActivityProvider active={active}>
        <DialogSelect id="activity-select" value="one" options={[{ value: 'one', label: 'One' }]} onChange={onChange} />
      </SurfaceActivityProvider>
    )
    const { rerender } = render(content(true))
    fireEvent.click(screen.getByRole('button', { name: 'One' }))
    expect(screen.getByRole('listbox')).toBeVisible()
    rerender(content(false))
    expect(screen.queryByRole('listbox')).toBeNull()
    fireEvent.keyDown(document, { key: 'Enter' })
    expect(onChange).not.toHaveBeenCalled()
    rerender(content(true))
    expect(screen.getByRole('listbox')).toBeVisible()
  })

  it('renders a placeholder when no option is selected', () => {
    render(
      <DialogSelect
        id="dialog-select"
        value={null}
        options={[
          { value: 'one', label: 'One' },
          { value: 'two', label: 'Two' },
        ]}
        onChange={vi.fn()}
        placeholder="Select pool"
      />,
    )

    expect(screen.getByRole('button', { name: /select pool/i })).toBeInTheDocument()
  })

  it('supports custom trigger and option rendering', () => {
    const onChange = vi.fn()

    render(
      <DialogSelect
        id="dialog-select"
        value="two"
        options={[
          { value: 'one', label: 'One' },
          { value: 'two', label: 'Two' },
        ]}
        onChange={onChange}
        renderValue={(option) => (
          <span>{option ? `Selected ${option.label}` : 'Nothing selected'}</span>
        )}
        renderOption={(option, selected) => (
          <span>{selected ? `Active ${option.label}` : `Choice ${option.label}`}</span>
        )}
      />,
    )

    fireEvent.click(screen.getByRole('button', { name: /selected two/i }))

    expect(screen.getByRole('option', { name: /choice one/i })).toBeInTheDocument()
    expect(screen.getByRole('option', { name: /active two/i })).toBeInTheDocument()

    fireEvent.click(screen.getByRole('option', { name: /choice one/i }))

    expect(onChange).toHaveBeenCalledWith('one')
  })

  it('keeps downward placement inside a modal while rendering above the modal stack', () => {
    render(
      <div role="dialog" aria-modal="true">
        <DialogSelect
          id="dialog-select"
          value="one"
          options={[
            { value: 'one', label: 'One' },
            { value: 'two', label: 'Two' },
          ]}
          onChange={vi.fn()}
        />
      </div>,
    )

    const dialog = screen.getByRole('dialog')
    const trigger = screen.getByRole('button', { name: /one/i })

    vi.spyOn(dialog, 'getBoundingClientRect').mockReturnValue({
      x: 100,
      y: 80,
      top: 80,
      left: 100,
      bottom: 320,
      right: 420,
      width: 320,
      height: 240,
      toJSON: () => ({}),
    })
    vi.spyOn(trigger, 'getBoundingClientRect').mockReturnValue({
      x: 132,
      y: 252,
      top: 252,
      left: 132,
      bottom: 292,
      right: 332,
      width: 200,
      height: 40,
      toJSON: () => ({}),
    })

    fireEvent.click(trigger)

    const listbox = screen.getByRole('listbox')
    expect(listbox).toHaveStyle({ top: '296px' })
    expect(listbox).toHaveStyle({ bottom: '' })
    expect(listbox).toHaveClass('z-[80]')
  })
})
