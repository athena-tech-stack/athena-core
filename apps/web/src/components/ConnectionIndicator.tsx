interface ConnectionIndicatorProps {
  count: number
  title?: string
}

export function ConnectionIndicator({
  count,
  title,
}: ConnectionIndicatorProps) {
  const connected = count > 0
  return (
    <span
      className={`flex items-center gap-1 text-[10.5px] font-medium ${
        connected ? 'text-success' : 'text-fg-muted'
      }`}
      title={title}
    >
      <span
        className={`h-1.5 w-1.5 rounded-full ${
          connected ? 'bg-success' : 'bg-fg-subtle'
        }`}
      />
      {count} connected
    </span>
  )
}
