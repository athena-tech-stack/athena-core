import type { ReactNode } from 'react'

export default function GateRule({
  target,
  condition,
}: {
  target: ReactNode
  condition?: string
}) {
  return (
    <div className="grid min-h-6 min-w-0 grid-cols-[minmax(0,min(16rem,60%))_minmax(0,1fr)] items-center gap-x-4">
      <div className="flex min-w-0 items-center break-words text-fg">{target}</div>
      {condition ? (
        <div className="flex min-w-0">
          <span className="max-w-full break-words rounded border border-line bg-bg-secondary px-2 py-0.5 font-mono text-xs text-fg">
            {condition}
          </span>
        </div>
      ) : null}
    </div>
  )
}
