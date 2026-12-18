import LabsLink from '@/components/ui/LabsLink'
import StateView from '@/components/ui/StateView'
import { Compass } from 'lucide-react'

export default function NotFoundPage() {
  return (
    <StateView
      icon={Compass}
      titleLevel={1}
      title="Page not found"
      description="This page doesn't seem to exist."
      action={<LabsLink />}
      className="py-12"
    />
  )
}
