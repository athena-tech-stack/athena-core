import { createRequire } from 'node:module'
import path from 'node:path'
import { fileURLToPath } from 'node:url'
import { frontendGuardConfig } from './eslint-rules.js'

// External shared/overlay sources need their own ESLint base directory. Reuse
// the invoking app's installed tools and the same ownership config as its lint.
const require = createRequire(path.resolve('package.json'))
const { ESLint } = require('eslint')
const parser = require('@typescript-eslint/parser')
const root = fileURLToPath(new URL('../..', import.meta.url))
// This ownership-only pass cannot validate directives for general lint rules.
// The application's full lint configuration owns those directives.
const eslint = new ESLint({ cwd: root, overrideConfigFile: true, overrideConfig: [
  { linterOptions: { reportUnusedDisableDirectives: 'off' } },
  frontendGuardConfig(parser, root),
] })
const results = await eslint.lintFiles(['packages/athena-frontend', ...process.argv.slice(2)])
const output = await (await eslint.loadFormatter('stylish')).format(results)
if (output) process.stdout.write(output)
if (results.some(result => result.errorCount || result.warningCount)) process.exitCode = 1
