import type { ReactNode } from 'react'
import { AlertCircle, type LucideIcon } from 'lucide-react'
import StateView from './StateView'
import { cn } from '@/utils/cn'

type CollectionStateProps = {
  title: ReactNode
  description?: ReactNode
  className?: string
} & (
  | { kind: 'error'; onRetry: () => void | Promise<unknown> }
  | { kind: 'empty'; icon: LucideIcon }
)

/** Collection framing stays distinct from the shared state body. */
export default function CollectionState(props: CollectionStateProps) {
  return (
    <div className={cn('rounded-lg border border-line p-8', props.kind === 'empty' && 'border-dashed', props.className)}>
      <StateView
        scope="section"
        icon={props.kind === 'error' ? AlertCircle : props.icon}
        tone={props.kind === 'error' ? 'error' : 'neutral'}
        title={props.title}
        description={props.description}
        role={props.kind === 'error' ? 'alert' : undefined}
        onRetry={props.kind === 'error' ? props.onRetry : undefined}
      />
    </div>
  )
}
