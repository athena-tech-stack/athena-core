export interface CommandOption {
  value: string
  label: string
  current?: boolean
  description: string
}

interface CommandOptionDropdownProps {
  options: CommandOption[]
  selectedIndex: number
  onSelect: (option: CommandOption) => void
}

export default function CommandOptionDropdown({
  options,
  selectedIndex,
  onSelect,
}: CommandOptionDropdownProps) {
  if (options.length === 0) return null

  return (
    <div className="command-dropdown">
      {options.map((option, index) => (
        <div
          key={option.value}
          className={`command-item ${index === selectedIndex ? 'command-item-selected' : ''}`}
          onClick={() => onSelect(option)}
          onMouseDown={(event) => event.preventDefault()}
        >
          <span className="command-name">{option.label}</span>
          <span className="command-description">{option.description}</span>
          {option.current && <span aria-label="Current selection" className="ml-auto pl-3 text-athena-400 text-xs">✓</span>}
        </div>
      ))}
    </div>
  )
}
