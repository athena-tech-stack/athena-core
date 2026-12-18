import { lazy, Suspense, type ReactNode } from 'react'
import { Routes, Route, Navigate } from 'react-router-dom'
import { RealTimeProvider } from '@/context/RealTimeContext'
import { DiscoveryProvider } from '@/context/DiscoveryContext'
import { ErrorBoundary } from '@/components/ErrorBoundary'
import { DesktopAppGuard, RedirectIfAuthenticated, RequireAuth } from '@/components/RouteGuards'
import Layout from '@/components/Layout'
import PageLoader from '@/components/PageLoader'
import MobileUnsupportedPage from '@/pages/MobileUnsupportedPage'
import NotFoundPage from '@/pages/NotFoundPage'
import { useUserEvents } from '@/hooks/useUserEvents'
import StaleChunkRecoveryReady from '@/components/StaleChunkRecoveryReady'
import { ProductAuthLayout } from '@product/surfaces/auth'
import CLIAuthPage from '@/pages/CLIAuthPage'
import ForgotPasswordPage from '@/pages/ForgotPasswordPage'
import LoginPage from '@/pages/LoginPage'
import RegisterPage from '@/pages/RegisterPage'
import ResetPasswordPage from '@/pages/ResetPasswordPage'
import AuthCompletePage from '@/pages/AuthCompletePage'
import McpAuthorizePage from '@/pages/McpAuthorizePage'
import VerifyEmailPage from '@/pages/VerifyEmailPage'

const InvitePage = lazy(() => import('@/pages/InvitePage'))
const LabsPage = lazy(() => import('@/pages/LabsPage'))
const LabPage = lazy(() => import('@/pages/LabPage'))
const InspectorPage = lazy(() => import('@/pages/InspectorPage'))
const ReferencePage = lazy(() => import('@/pages/ReferencePage'))
const SettingsPage = lazy(() => import('@/pages/SettingsPage'))

function AuthenticatedDesktopEvents({ children }: { children: ReactNode }) {
  useUserEvents()
  return <DesktopAppGuard>{children}</DesktopAppGuard>
}

function AuthenticatedDesktop({ children }: { children: ReactNode }) {
  return (
    <RequireAuth>
      <AuthenticatedDesktopEvents>{children}</AuthenticatedDesktopEvents>
    </RequireAuth>
  )
}

interface AppRouterProps {
  children: ReactNode
}

/** Products supply public pages; application routes and lifecycle have one owner. */
export default function AppRouter({ children }: AppRouterProps) {
  const publicRoutes = (
    <>
      {children}
      <Route path="/invite/:token" element={<InvitePage />} />
      <Route path="/login" element={<RedirectIfAuthenticated><LoginPage /></RedirectIfAuthenticated>} />
      <Route path="/register" element={<RedirectIfAuthenticated><RegisterPage /></RedirectIfAuthenticated>} />
      <Route path="/forgot-password" element={<RedirectIfAuthenticated><ForgotPasswordPage /></RedirectIfAuthenticated>} />
      <Route path="/reset-password" element={<ResetPasswordPage />} />
      <Route path="/verify-email" element={<VerifyEmailPage />} />
      <Route path="/auth/complete" element={<AuthCompletePage />} />
      <Route path="/auth/mcp" element={<McpAuthorizePage />} />
      <Route path="/auth/cli" element={<CLIAuthPage />} />
      <Route
        path="*"
        element={
          <ProductAuthLayout>
            <NotFoundPage />
          </ProductAuthLayout>
        }
      />
    </>
  )
  return (
    <ErrorBoundary scope="viewport">
      <RealTimeProvider>
        <Suspense fallback={<PageLoader />}>
          <Routes>
            {publicRoutes}

            <Route
              path="/app/mobile-unsupported"
              element={
                <RequireAuth>
                  <MobileUnsupportedPage />
                </RequireAuth>
              }
            />

            <Route
              path="/app/labs/:labId/inspectors/:inspectorId"
              element={(
                <AuthenticatedDesktop>
                  <DiscoveryProvider>
                    <ErrorBoundary scope="viewport">
                      <InspectorPage />
                    </ErrorBoundary>
                  </DiscoveryProvider>
                </AuthenticatedDesktop>
              )}
            />
            <Route
              path="/app"
              element={
                <AuthenticatedDesktop>
                  <Layout />
                </AuthenticatedDesktop>
              }
            >
              <Route index element={<Navigate to="/app/labs" replace />} />
              <Route path="labs" element={<LabsPage />} />
              <Route path="labs/:labId/open/:referenceType/:referenceId" element={<ReferencePage />} />
              <Route
                path="labs/:labId"
                element={
                  <ErrorBoundary scope="page">
                    <LabPage />
                  </ErrorBoundary>
                }
              />
              <Route path="settings" element={<SettingsPage />} />
              <Route path="*" element={<NotFoundPage />} />
            </Route>
          </Routes>
          <StaleChunkRecoveryReady />
        </Suspense>
      </RealTimeProvider>
    </ErrorBoundary>
  )
}
