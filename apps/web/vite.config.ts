import { defineConfig } from 'vite'
import react from '@vitejs/plugin-react'
import path from 'path'

import { productSurfaceAliases } from './product-aliases'

const srcRoot = path.resolve(__dirname, './src')

function manualChunks(id: string): string | undefined {
  const normalized = id.split(path.sep).join('/')
  if (normalized.includes('/node_modules/')) {
    if (
      normalized.includes('/node_modules/react/')
      || normalized.includes('/node_modules/react-dom/')
      || normalized.includes('/node_modules/react-router-dom/')
      || normalized.includes('/node_modules/@tanstack/react-query/')
      || normalized.includes('/node_modules/zustand/')
    ) {
      return 'vendor-react'
    }
    if (
      normalized.includes('/node_modules/@xyflow/react/')
      || normalized.includes('/node_modules/dagre/')
    ) {
      return 'vendor-dag'
    }
  }
  return undefined
}

export default defineConfig(() => ({
  plugins: [react()],
  resolve: {
    dedupe: [
      'react',
      'react-dom',
      'react-router-dom',
      '@tanstack/react-query',
      'zustand',
      'lucide-react',
      '@xyflow/react',
      'dagre',
      'react-markdown',
      'remark-breaks',
      'remark-gfm',
    ],
    alias: [
      {
        find: '@athena/docs-catalog',
        replacement: path.resolve(__dirname, '../../packages/athena-core-control/catalog/docs'),
      },
      {
        find: '@athena/frontend',
        replacement: path.resolve(__dirname, '../../packages/athena-frontend'),
      },
      {
        find: '@/entry/AppEntry',
        replacement: path.resolve(srcRoot, 'generated/ProductAppEntry.tsx'),
      },
      ...productSurfaceAliases(srcRoot),
      {
        find: '@athena/contracts',
        replacement: path.resolve(
          __dirname,
          '../../packages/athena-contracts/src',
        ),
      },
      {
        find: '@',
        replacement: srcRoot,
      },
    ],
  },
  esbuild: {
    pure: ['console.log', 'console.debug'],
  },
  build: {
    // Emit fonts as same-origin assets, as required by the app's font-src CSP.
    assetsInlineLimit: (filePath) => /\.(woff2?|ttf|otf|eot)$/i.test(filePath) ? false : undefined,
    rollupOptions: {
      output: {
        manualChunks,
      },
    },
  },
}))
