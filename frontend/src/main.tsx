import { StrictMode } from 'react'
import { createRoot } from 'react-dom/client'
import { QueryClientProvider } from '@tanstack/react-query'
import { setNonce } from 'get-nonce'
import { BrowserRouter } from 'react-router-dom'
import './index.css'
import { App } from './App'
import { createQueryClient } from './api/queryClient'
import { LiveProvider } from './state/live'
import { TenantProvider } from './state/tenant'

// Radix's scroll lock injects a <style> element; under the gateway's policy it needs the page's nonce.
const nonce = document.querySelector('meta[name="csp-nonce"]')?.getAttribute('content')
if (nonce && nonce !== '__CSP_NONCE__') setNonce(nonce)

const queryClient = createQueryClient()
const root = document.getElementById('root')
if (!root) throw new Error('missing #root')

createRoot(root).render(
  <StrictMode>
    <QueryClientProvider client={queryClient}>
      <LiveProvider>
        <TenantProvider>
          <BrowserRouter>
            <App />
          </BrowserRouter>
        </TenantProvider>
      </LiveProvider>
    </QueryClientProvider>
  </StrictMode>,
)
