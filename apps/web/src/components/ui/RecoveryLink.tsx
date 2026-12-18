import { ArrowRight } from 'lucide-react'
import { Link, type LinkProps } from 'react-router-dom'
import { recoveryActionClassName } from '@athena/frontend/RetryButton'
import { cn } from '@/utils/cn'

/** Navigation out of a state shares one label, arrow, and gold treatment. */
export default function RecoveryLink({ children, className, ...props }: LinkProps) {
  return (
    <Link {...props} className={cn(recoveryActionClassName, 'text-sm', className)}>
      {children}
      <ArrowRight aria-hidden="true" className="h-4 w-4" />
    </Link>
  )
}
