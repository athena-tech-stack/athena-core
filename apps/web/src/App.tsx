import { Navigate, Route } from 'react-router-dom'
import AppRouter from '@/app/AppRouter'

export default function App() {
  return (
    <AppRouter>
      <Route path="/" element={<Navigate to="/app/labs" replace />} />
    </AppRouter>
  )
}
