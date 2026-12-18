import { useSurfaceActive } from '@/context/SurfaceActivityContext'
import type { ReactNode } from 'react'
import { useEffect, useId, useState } from 'react'
import { createPortal } from 'react-dom'
import { Check, ChevronDown } from 'lucide-react'
import { useButtonListbox } from './useButtonListbox'
import { useDropdownPosition } from './useDropdownPosition'

export interface DialogSelectOption {
  value: string
  label: string
  disabled?: boolean
}

interface DialogSelectProps {
  appearance?: 'field' | 'toolbar'
  id: string
  value: string | null
  options: DialogSelectOption[]
  onChange: (value: string) => void
  disabled?: boolean
  placeholder?: ReactNode
  renderValue?: (option: DialogSelectOption | null, value: string | null) => ReactNode
  renderOption?: (option: DialogSelectOption, selected: boolean) => ReactNode
}

export default function DialogSelect({
  id,
  appearance = 'field',
  value,
  options,
  onChange,
  disabled = false,
  placeholder = 'Select an option',
  renderValue,
  renderOption,
}: DialogSelectProps) {
  const active = useSurfaceActive()
  const [open, setOpen] = useState(false)
  const { triggerRef, menuRef, onTriggerKeyDown, onMenuKeyDown, dismiss } = useButtonListbox(
    active && open && !disabled, () => setOpen(false), () => setOpen(true),
  )
  const menuPosition = useDropdownPosition(active && open && !disabled, triggerRef, 224)
  const menuId = useId()
  const selectedOption = options.find((option) => option.value === value) ?? null
  const fitOptions = appearance === 'toolbar'
  const alignRight = fitOptions && menuPosition &&
    menuPosition.left + menuPosition.width / 2 > window.innerWidth / 2

  useEffect(() => {
    if (disabled) {
      setOpen(false)
    }
  }, [disabled])

  const menu = active && open && !disabled && menuPosition && typeof document !== 'undefined' ? createPortal(
    <div
      id={menuId}
      ref={menuRef}
      tabIndex={-1}
      onKeyDown={onMenuKeyDown}
      role="listbox"
      aria-labelledby={id}
      style={{
        left: alignRight ? undefined : menuPosition.left,
        right: alignRight ? window.innerWidth - menuPosition.left - menuPosition.width : undefined,
        top: menuPosition.top,
        bottom: menuPosition.bottom,
        width: fitOptions ? 'max-content' : menuPosition.width,
        minWidth: fitOptions ? menuPosition.width : undefined,
        maxWidth: fitOptions
          ? (alignRight ? menuPosition.left + menuPosition.width : window.innerWidth - menuPosition.left) - 12
          : undefined,
        maxHeight: menuPosition.maxHeight,
      }}
      className="fixed z-[80] overflow-y-auto rounded-lg border border-line bg-bg py-1 shadow-lg"
    >
      {options.map((option) => {
        const selected = option.value === value
        return (
          <button
            key={option.value}
            type="button"
            role="option"
            tabIndex={-1}
            aria-selected={selected}
            disabled={option.disabled}
            onClick={() => {
              onChange(option.value)
              dismiss(true)
            }}
            className="flex w-full items-center gap-2 px-3 py-2 text-left text-sm text-fg transition-colors hover:bg-bg-secondary focus-visible:bg-bg-secondary disabled:cursor-not-allowed disabled:opacity-50"
          >
            <span className="flex w-4 shrink-0 items-center justify-center">
              {selected ? <Check className="h-3.5 w-3.5 text-success" /> : null}
            </span>
            {renderOption ? renderOption(option, selected) : (
              <span className="min-w-0 truncate">{option.label}</span>
            )}
          </button>
        )
      })}
    </div>,
    document.body,
  ) : null

  const fallbackValue = selectedOption?.label ?? value
  const triggerContent = renderValue
    ? renderValue(selectedOption, value)
    : fallbackValue != null
      ? <span className="block min-w-0 truncate">{fallbackValue}</span>
      : typeof placeholder === 'string'
        ? <span className="block min-w-0 truncate text-fg-muted">{placeholder}</span>
        : placeholder

  return (
    <>
      <div className="relative">
        <button
          ref={triggerRef}
          onKeyDown={onTriggerKeyDown}
          id={id}
          type="button"
          aria-haspopup="listbox"
          aria-expanded={open}
          aria-controls={open ? menuId : undefined}
          onClick={() => setOpen((current) => !current)}
          disabled={disabled}
          className={`flex w-full items-center justify-between text-left outline-none transition-colors disabled:cursor-not-allowed disabled:opacity-60 ${appearance === 'toolbar' ? 'h-8 gap-2 rounded-md px-2 text-xs text-fg-muted hover:bg-bg-secondary/60 focus-visible:ring-1 focus-visible:ring-athena-400' : 'rounded border border-line bg-bg px-3 py-2 text-sm text-fg focus:border-athena-400'}`}
        >
          <span className="min-w-0 flex-1">{triggerContent}</span>
          <ChevronDown
            className={`h-4 w-4 shrink-0 text-fg-muted transition-transform ${open ? 'rotate-180' : ''}`}
          />
        </button>
      </div>
      {menu}
    </>
  )
}
