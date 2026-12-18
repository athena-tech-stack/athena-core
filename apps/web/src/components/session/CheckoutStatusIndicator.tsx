import { AlertCircle } from 'lucide-react'
import TooltipButton from '@/components/ui/TooltipButton'

export default function CheckoutStatusIndicator({ label, message }: {
  label: string
  message: string
}) {
  return (
    <TooltipButton label={label} content={message} className="text-error">
      <AlertCircle aria-hidden="true" className="h-3.5 w-3.5" />
    </TooltipButton>
  )
}
