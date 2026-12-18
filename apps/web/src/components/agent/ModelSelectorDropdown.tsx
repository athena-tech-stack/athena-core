import type { ModelPickerOption } from './modelPicker'

export default function ModelSelectorDropdown({ options, selectedIndex, onSelect }: {
  options: ModelPickerOption[]
  selectedIndex: number
  onSelect: (option: ModelPickerOption) => void
}) {
  if (!options.length) return null
  return (
    <div className="command-dropdown">
      {options.map((option, index) => (
        <div
          key={option.id}
          aria-disabled={!option.selectable}
          title={option.detail}
          className={`command-item ${index === selectedIndex ? 'command-item-selected' : ''} ${option.selectable ? '' : 'command-item-disabled'}`}
          onClick={() => { if (option.selectable) onSelect(option) }}
          onMouseDown={event => event.preventDefault()}
        >
          <span className="command-name">{option.label}</span>
          {option.description && <span className="command-description">{option.description}</span>}
          {option.current && <span className="ml-auto pl-3 text-athena-400 text-xs">✓</span>}
        </div>
      ))}
    </div>
  )
}
