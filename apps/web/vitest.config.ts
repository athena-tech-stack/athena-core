import { defineConfig } from 'vitest/config'
import react from '@vitejs/plugin-react'
import path from 'path'

import { productSurfaceAliases } from './product-aliases'

const srcRoot = path.resolve(__dirname, './src')

export default defineConfig({
  plugins: [react()],
  test: {
    environment: 'jsdom',
    globals: true,
    setupFiles: ['./src/test/setup.ts'],
    coverage: {
      provider: 'v8',
      reporter: ['text', 'html', 'cobertura'],
      reportsDirectory: '../../testing/reports/coverage/web',
      all: true,
      include: ['src/**/*.{ts,tsx}'],
      exclude: ['src/**/*.d.ts'],
    },
  },
  server: { fs: { allow: [path.resolve(__dirname, '../..')] } },
  resolve: {
    dedupe: ['react', 'react-dom', 'react-router-dom', '@tanstack/react-query', 'zustand', 'lucide-react', '@xyflow/react'],
    alias: [
      {
        find: '@athena/inspector-assets',
        replacement: path.resolve(__dirname, '../../packages/athena-daemon-runtime-service/assets/inspector'),
      },
      {
        find: '@athena/frontend',
        replacement: path.resolve(__dirname, '../../packages/athena-frontend'),
      },
      {
        find: '@athena/docs-catalog',
        replacement: path.resolve(__dirname, '../../packages/athena-core-control/catalog/docs'),
      },
      ...productSurfaceAliases(srcRoot),
      {
        find: '@',
        replacement: srcRoot,
      },
    ],
  },
})
