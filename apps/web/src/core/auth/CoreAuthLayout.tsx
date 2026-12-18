import type { ReactNode } from 'react'

import CoreAuthBrand from '@/core/auth/CoreAuthBrand'

interface CoreAuthLayoutProps {
  children: ReactNode
}

export default function CoreAuthLayout({ children }: CoreAuthLayoutProps) {
  return (
    <div className="min-h-screen bg-bg">
      <div className="mx-auto flex min-h-screen w-full max-w-md flex-col px-6 py-10">
        <CoreAuthBrand />
        <main className="flex flex-1 items-center justify-center py-12">
          <div className="w-full">{children}</div>
        </main>
      </div>
    </div>
  )
}
