import StateView from '@/components/ui/StateView'

interface InspectorStatusProps {
  message: string
  onDismiss?: () => void
  onRetry?: () => void | Promise<unknown>
  role?: 'status' | 'alert'
}

/** A compact message inside the existing inspector surface. */
export default function InspectorStatus({ message, onRetry, onDismiss, role = 'status' }: InspectorStatusProps) {
  return (
    <StateView scope="message" title={message} role={role} onRetry={onDismiss ? undefined : onRetry} action={onDismiss ? <button type="button" className="btn-ghost btn-sm" onClick={onDismiss}>Dismiss</button> : undefined} />
  )
}
