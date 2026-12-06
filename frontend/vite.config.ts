import { defineConfig } from 'vite'
import pkg from './package.json'
import vue from '@vitejs/plugin-vue'

// Dev server proxies to the SSH-tunneled staging entry (127.0.0.1:8082 ->
// server nginx -> business backend -> data service). Production build is
// served by the same-origin nginx, so no proxy is involved there.
const proxy = {
  '/api': { target: 'http://127.0.0.1:8082', changeOrigin: true },
  '/health': { target: 'http://127.0.0.1:8082', changeOrigin: true },
  '/ready': { target: 'http://127.0.0.1:8082', changeOrigin: true },
}

export default defineConfig({
  plugins: [vue()],
  define: { __APP_VERSION__: JSON.stringify(pkg.version) },
  server: { host: '127.0.0.1', port: 5173, proxy },
  preview: { host: '127.0.0.1', port: 4173, proxy },
})
