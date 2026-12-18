import { useSurfaceActive } from '@/context/SurfaceActivityContext'
import type { ReactNode } from 'react'
import { useEffect, useId, useState } from 'react'
import { createPortal } from 'react-dom'
import { Check, ChevronDown } from 'lucide-react'
import { useButtonListbox } from './useButtonListbox'
import { useDropdownPosition } from './useDropdownPosition'

export interface DialogMultiSelectOption {
  value: string
  label: string
  disabled?: boolean
}

interface DialogMultiSelectProps {
  id: string
  values: string[]
  options: DialogMultiSelectOption[]
  onChange: (values: string[]) => void
  disabled?: boolean
  placeholder?: ReactNode
  renderValue?: (options: DialogMultiSelectOption[]) => ReactNode
  renderOption?: (option: DialogMultiSelectOption, selected: boolean) => ReactNode
}

export default function DialogMultiSelect({
  id,
  values,
  options,
  onChange,
  disabled = false,
  placeholder = 'Select options',
  renderValue,
  renderOption,
}: DialogMultiSelectProps) {
  const active = useSurfaceActive()
  const [open, setOpen] = useState(false)
  const { triggerRef, menuRef, onTriggerKeyDown, onMenuKeyDown } = useButtonListbox(
    active && open && !disabled, () => setOpen(false), () => setOpen(true),
  )
  const menuPosition = useDropdownPosition(active && open && !disabled, triggerRef, 280)
  const menuId = useId()
  const selected = new Set(values)
  const selectedOptions = options.filter((option) => selected.has(option.value))

  useEffect(() => {
    if (disabled) setOpen(false)
  }, [disabled])

  const menu = active && open && !disabled && menuPosition && typeof document !== 'undefined' ? createPortal(
    <div
      id={menuId}
      ref={menuRef}
      tabIndex={-1}
      onKeyDown={onMenuKeyDown}
      role="listbox"
      aria-labelledby={id}
      aria-multiselectable="true"
      style={{
        left: menuPosition.left,
        top: menuPosition.top,
        bottom: menuPosition.bottom,
        width: menuPosition.width,
        maxHeight: menuPosition.maxHeight,
      }}
      className="fixed z-[80] overflow-y-auto rounded-lg border border-line bg-bg py-1 shadow-lg"
    >
      {options.map((option) => {
        const isSelected = selected.has(option.value)
        return (
          <button
            key={option.value}
            type="button"
            role="option"
            tabIndex={-1}
            aria-selected={isSelected}
            disabled={option.disabled}
            onClick={() => {
              onChange(isSelected
                ? values.filter((value) => value !== option.value)
                : [...values, option.value])
            }}
            className="flex w-full items-center gap-2 px-3 py-2 text-left text-sm text-fg transition-colors hover:bg-bg-secondary focus-visible:bg-bg-secondary disabled:cursor-not-allowed disabled:opacity-50"
          >
            <span className="flex w-4 shrink-0 items-center justify-center">
              {isSelected ? <Check className="h-3.5 w-3.5 text-success" /> : null}
            </span>
            <span className="min-w-0 flex-1">
              {renderOption ? renderOption(option, isSelected) : (
                <span className="block truncate">{option.label}</span>
              )}
            </span>
          </button>
        )
      })}
    </div>,
    document.body,
  ) : null

  const triggerContent = selectedOptions.length > 0
    ? renderValue?.(selectedOptions) ?? (
      <span className="block min-w-0 truncate">
        {selectedOptions.length === 1
          ? selectedOptions[0]?.label
          : `${selectedOptions.length} ${selectedOptions.length === 1 ? 'model' : 'models'} selected`}
      </span>
    )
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
          className="flex w-full items-center justify-between rounded border border-line bg-bg px-3 py-2 text-left text-sm text-fg outline-none transition-colors focus:border-athena-400 disabled:cursor-not-allowed disabled:opacity-60"
        >
          <span className="min-w-0 flex-1">{triggerContent}</span>
          <ChevronDown className={`h-4 w-4 shrink-0 text-fg-muted transition-transform ${open ? 'rotate-180' : ''}`} />
        </button>
      </div>
      {menu}
    </>
  )
}
