// @vitest-environment node
import { ESLint } from 'eslint'
import { describe, expect, it } from 'vitest'

const eslint = new ESLint()
describe('configured frontend ownership guards', () => {
  it.each([
    ['src/components/CliCommandCard.tsx', 'export const copy = () => navigator.clipboard.writeText("value")', 'clipboard-owner'],
    ['src/components/lab/WorkflowInputsForm.tsx', 'export const Field = () => <><label>Name</label><input /></>', 'field-association'],
    ['src/components/lab/WorkflowInputsForm.tsx', 'export const Field = () => <input id="unlabelled" />', 'field-association'],
    ['tailwind.config.js', 'export default { theme: { extend: { colors: { line: "#2A2A30" } } } }', 'foundation-owner'],
    ['src/config/colors.ts', 'export const status = "#D4AF37"', 'foundation-owner'],
    ['src/components/ui/Invalid.tsx', 'import { useLabs } from "@/api/hooks"; export { useLabs }', 'presentation-dependency'],
    ['src/components/ui/Invalid.tsx', 'export { default } from "@/components/session/SessionPanel"', 'presentation-dependency'],
  ])('rejects %s ownership regression', async (filePath, code, rule) => {
    const [result] = await eslint.lintText(code, { filePath })
    expect(result.messages.some(message => message.ruleId === `athena-frontend/${rule}` && message.severity === 2)).toBe(true)
  })

  it('allows native associated fields, semantic mappings and intentional palettes', async () => {
    for (const [filePath, code] of [
      ['src/components/lab/WorkflowInputsForm.tsx', 'export const Field = () => <><label htmlFor="name">Name</label><input id="name" /></>'],
      ['src/config/colors.ts', 'export const brand = "#123456"'],
      ['src/components/charts/Palette.ts', 'export const chart = "#D4AF37"'],
    ]) {
      const [result] = await eslint.lintText(code, { filePath })
      expect(result.messages.filter(message => message.ruleId?.startsWith('athena-frontend/'))).toEqual([])
    }
  })
})
