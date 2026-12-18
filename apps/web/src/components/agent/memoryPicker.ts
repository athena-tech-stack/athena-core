import type { CommandOption } from './CommandOptionDropdown'

const namespacePrefix = 'namespace:'

export function agentMemoryOptions(available: readonly string[], selected: readonly string[] | null): CommandOption[] {
  const current = new Set(selected)
  const namespaces = [...new Set([...available, ...current])].sort((a, b) => a.localeCompare(b))
  return [
    {
      value: 'all',
      label: 'All lab memory',
      description: 'Query every namespace',
      current: selected === null,
    },
    {
      value: 'none',
      label: 'No memory',
      description: 'Disable note access',
      current: selected?.length === 0,
    },
    ...namespaces.map((namespace) => ({
      value: namespacePrefix + namespace,
      label: namespace,
      description: current.has(namespace) ? 'Included in agent memory' : 'Add to agent memory',
      current: current.has(namespace),
    })),
  ]
}

export function toggleMemoryNamespace(selected: readonly string[] | null, value: string): string[] | null {
  if (value === 'all') return null
  if (value === 'none') return []
  const current = selected ?? []
  if (!value.startsWith(namespacePrefix)) throw new Error('Unknown memory namespace option')
  const namespace = value.slice(namespacePrefix.length)
  return current.includes(namespace)
    ? current.filter((entry) => entry !== namespace)
    : [...current, namespace].sort((a, b) => a.localeCompare(b))
}
