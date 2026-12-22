import { defineConfig } from 'vitest/config'
import react from '@vitejs/plugin-react'
import tailwindcss from '@tailwindcss/vite'

// Development only: `npm run dev` proxies the API to a running gateway (LEDGERFLOW_DEV_API, default 127.0.0.1:18080).
// The gateway refuses cross-origin browser requests, so the proxy drops the Origin and Sec-Fetch-* headers the browser
// attached to the dev server's origin. Production serves the UI and the API from the same gateway origin.
const target = process.env.LEDGERFLOW_DEV_API ?? 'http://127.0.0.1:18080'

export default defineConfig({
  plugins: [react(), tailwindcss()],
  build: { target: 'es2022', sourcemap: false, chunkSizeWarningLimit: 400 },
  server: {
    host: '127.0.0.1',
    port: 5173,
    strictPort: true,
    proxy: {
      '/v1': {
        target,
        changeOrigin: false,
        configure: (proxy) => {
          proxy.on('proxyReq', (req) => {
            req.removeHeader('origin')
            req.removeHeader('sec-fetch-site')
            req.removeHeader('sec-fetch-mode')
            req.removeHeader('sec-fetch-dest')
            req.setHeader('host', new URL(target).host)
          })
        },
      },
      '/ui-config.json': { target, changeOrigin: false },
    },
  },
  preview: { host: '127.0.0.1', port: 4173, strictPort: true },
  test: {
    environment: 'jsdom',
    globals: true,
    setupFiles: ['./src/test/setup.ts'],
    include: ['src/**/*.test.{ts,tsx}'],
    css: false,
  },
})
