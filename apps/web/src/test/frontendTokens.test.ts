// @vitest-environment node
import path from 'node:path'
import { pathToFileURL } from 'node:url'
import resolveConfig from 'tailwindcss/resolveConfig'
import { expect, it } from 'vitest'
import before from '@athena/frontend/testing/theme-before.json'
import { sharedTheme, palette } from '@athena/frontend/tokens.js'
import { STATUS_COLORS } from '@/config/colors'

it('preserves the entire resolved theme and runtime status correspondence', async () => {
  const config = (await import(/* @vite-ignore */ pathToFileURL(path.resolve('tailwind.config.js')).href)).default
  const resolved = resolveConfig(config)
  expect(resolved.theme).toEqual(resolveConfig({ content: [], theme: { extend: before.web } }).theme)
  expect(sharedTheme).toEqual(before.admin)
  expect(STATUS_COLORS.running).toBe(resolved.theme.colors.athena[500])
  expect(STATUS_COLORS.failed).toBe(resolved.theme.colors.error.DEFAULT)
  expect(palette.blue400.toLowerCase()).toBe(resolved.theme.colors.blue[400])
  expect(palette.orange500.toLowerCase()).toBe(resolved.theme.colors.orange[500])
  expect(palette.amber400.toLowerCase()).toBe(resolved.theme.colors.amber[400])
})
