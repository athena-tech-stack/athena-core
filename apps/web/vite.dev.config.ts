import path from 'node:path'
import { defineConfig, mergeConfig } from 'vite'
import productConfig from './vite.config'
import { localDevConfig } from './dev-server'

export default defineConfig((env) =>
  mergeConfig(productConfig(env), localDevConfig(path.resolve(__dirname, '../..'))),
)
