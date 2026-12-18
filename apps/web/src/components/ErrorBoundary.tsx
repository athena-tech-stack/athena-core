import RetryButton from '@athena/frontend/RetryButton'
import { Component, ErrorInfo, ReactNode } from 'react'
import { AlertCircle } from 'lucide-react'
import StateView from '@/components/ui/StateView'

interface Props {
  children: ReactNode
  scope: 'viewport' | 'page'
  fallback?: ReactNode
  onError?: (error: Error, errorInfo: ErrorInfo) => void
}

interface State {
  hasError: boolean
}

export class ErrorBoundary extends Component<Props, State> {
  constructor(props: Props) {
    super(props)
    this.state = { hasError: false }
  }

  static getDerivedStateFromError(): State {
    return { hasError: true }
  }

  componentDidCatch(error: Error, errorInfo: ErrorInfo): void {
    console.error('ErrorBoundary caught an error:', error instanceof Error ? error.message : String(error))
    this.props.onError?.(error, errorInfo)
  }

  render(): ReactNode {
    if (this.state.hasError) {
      if (this.props.fallback) {
        return this.props.fallback
      }
      return <ErrorFallback scope={this.props.scope} onRetry={() => this.setState({ hasError: false })} />
    }

    return this.props.children
  }
}

interface ErrorFallbackProps {
  scope: Props['scope']
  onRetry: () => void
}

function ErrorFallback({ scope, onRetry }: ErrorFallbackProps) {
  return (
    <StateView
      scope={scope}
      icon={AlertCircle}
      tone="error"
      title="This view could not be displayed"
      description="Try reopening the view."
      role="alert"
      action={<RetryButton onClick={onRetry}>Try again</RetryButton>}
    />
  )
}
