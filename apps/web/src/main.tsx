import React from 'react'
import ReactDOM from 'react-dom/client'
import { BrowserRouter } from 'react-router-dom'
import App from '@/entry/AppEntry'
import PrincipalQueryClientProvider from '@/api/PrincipalQueryClientProvider'
import { reloadOnceForVitePreloadError } from '@/utils/staleChunkReload'
import 'katex/dist/katex.min.css'
import './index.css'

window.addEventListener('vite:preloadError', (event) => {
  if (reloadOnceForVitePreloadError()) {
    event.preventDefault()
  }
})

ReactDOM.createRoot(document.getElementById('root')!).render(
  <React.StrictMode>
    <PrincipalQueryClientProvider>
      {/* Session URL selection commits with the action that changes its intent. */}
      <BrowserRouter useTransitions={false}>
        <App />
      </BrowserRouter>
    </PrincipalQueryClientProvider>
  </React.StrictMode>,
)
