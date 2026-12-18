import { Command } from './commands'

interface CommandDropdownProps {
  commands: Command[]
  selectedIndex: number
  onSelect: (command: Command) => void
}

export default function CommandDropdown({ commands, selectedIndex, onSelect }: CommandDropdownProps) {
  if (commands.length === 0) return null

  return (
    <div className="command-dropdown">
      {commands.map((cmd, i) => (
        <button
          key={cmd.name}
          type="button"
          tabIndex={-1}
          aria-pressed={cmd.checked}
          className={`command-item w-full text-left ${i === selectedIndex ? 'command-item-selected' : ''}`}
          onClick={() => onSelect(cmd)}
          onMouseDown={(e) => e.preventDefault()} // Prevent input blur
        >
          <span className="command-name">/{cmd.name}</span>
          <span className="command-description">{cmd.description}</span>
          {cmd.checked && <span aria-hidden="true" className="ml-auto pl-3 text-athena-400 text-xs">✓</span>}
        </button>
      ))}
    </div>
  )
}
