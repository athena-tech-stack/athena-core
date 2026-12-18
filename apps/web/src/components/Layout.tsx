import { Outlet } from 'react-router-dom'
import AppShellHeader from '@/components/AppShellHeader'
import { DiscoveryProvider } from '@/context/DiscoveryContext'

export default function Layout() {
  return (
    <div className="relative flex h-screen min-h-screen flex-col overflow-hidden bg-bg">
      <AppShellHeader />

      {/* Main content */}
      <main className="flex min-h-0 flex-1 flex-col">
        <DiscoveryProvider>
          <Outlet />
        </DiscoveryProvider>
      </main>
    </div>
  )
}
