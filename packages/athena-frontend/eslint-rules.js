import { sharedTheme, palette } from './tokens.js'

const propertyName = (node) => node?.computed ? node.property?.value : node?.property?.name
const keyName = (node) => node.key?.name ?? node.key?.value
const isTest = (path) => /\/(?:__tests__|test|testing)\/|\.(?:test|spec)\./.test(path)
const rule = (message, create) => ({ meta: { type: 'problem', schema: [], messages: { boundary: message } }, create })
const report = (context, node) => context.report({ node, messageId: 'boundary' })
const colorValues = new Set(JSON.stringify([sharedTheme.colors, palette]).match(/#[0-9a-fA-F]{6,8}/g).map(value => value.toLowerCase()))

export const frontendRules = {
  'clipboard-owner': rule('Use @athena/frontend/useClipboard for clipboard settlement and feedback.', context => {
    if (isTest(context.filename) || context.filename.endsWith('/athena-frontend/useClipboard.ts')) return {}
    return { CallExpression(node) {
      const member = node.callee
      if (member.type === 'MemberExpression' && propertyName(member) === 'writeText'
        && member.object.type === 'MemberExpression' && propertyName(member.object) === 'clipboard') report(context, node)
    } }
  }),
  'field-association': rule('Associate this migrated field using useField props or an explicit accessible association.', context => {
    if (!/\/(WorkflowInputsForm|ConfigGate|CreditDefaultsSection|TeamCreditGrantDialogs)\.tsx$/.test(context.filename)) return {}
    const labels = new Set()
    const controls = []
    const value = attribute => attribute?.value && context.sourceCode.getText(attribute.value)
    return { JSXOpeningElement(node) {
      const name = node.name.name
      const attributes = node.attributes.filter(attr => attr.type === 'JSXAttribute')
      const has = key => attributes.some(attr => attr.name.name === key)
      const spread = key => node.attributes.some(attr => attr.type === 'JSXSpreadAttribute'
        && attr.argument.type === 'MemberExpression' && propertyName(attr.argument) === key)
      if (name === 'label' && !has('htmlFor') && !spread('labelProps')) report(context, node)
      if (name === 'label' && has('htmlFor')) labels.add(value(attributes.find(attr => attr.name.name === 'htmlFor')))
      const control = ['input', 'select', 'textarea'].includes(name)
        || attributes.some(attr => attr.name.name === 'role' && attr.value?.value === 'switch')
      if (control && !has('aria-label') && !has('aria-labelledby') && !spread('controlProps')) {
        controls.push({ node, id: value(attributes.find(attr => attr.name.name === 'id')) })
      }
    }, 'Program:exit'() {
      for (const { node, id } of controls) if (!id || !labels.has(id)) report(context, node)
    } }
  }),
  'foundation-owner': rule('Consume the shared frontend foundation here; keep semantic mapping in this presentation owner.', context => {
    if (isTest(context.filename)) return {}
    if (context.filename.endsWith('/tailwind.config.js')) return { Property(node) {
      if (['colors', 'fontFamily', 'boxShadow', 'backgroundImage'].includes(keyName(node))
        && node.value.type === 'ObjectExpression') report(context, node)
    } }
    if (!/\/src\/(config\/colors|components\/dag\/(DagCanvas|EditableDagCanvas|NestedWorkflowCanvas|nodePresentation|edgePresentation))\.[jt]sx?$/.test(context.filename)) return {}
    return { Literal(node) {
      if (typeof node.value === 'string' && colorValues.has(node.value.toLowerCase())) report(context, node)
    } }
  }),
  'presentation-dependency': rule('Generic presentation must not depend on feature API, stores, or query state.', context => {
    if (isTest(context.filename) || !/\/(components\/ui|packages\/athena-frontend)\//.test(context.filename)) return {}
    return { 'ImportDeclaration, ExportNamedDeclaration, ExportAllDeclaration'(node) {
      if (!node.source) return
      if (/(?:^|\/)(api|stores|features)(?:\/|$)|^(@tanstack\/react-query|zustand)(\/|$)/.test(node.source.value)
        || /(?:@\/components\/|\.\.\/)(session|run|lab|dag|compute|settings|panels|inspectors|git)\//.test(node.source.value)) report(context, node)
    } }
  }),
}

// This same flat-config entry is used by web, Hosted overlays, relocated admin,
// and the violating-fixture tests. Existing application lint remains separate.
export function frontendGuardConfig(parser, basePath) {
  return {
    name: 'athena/frontend-ownership',
    basePath,
    files: ['**/*.{js,ts,tsx}'],
    ignores: ['**/node_modules/**', '**/dist/**', '**/src/api/generated/**'],
    languageOptions: { parser, parserOptions: { ecmaFeatures: { jsx: true } } },
    plugins: { 'athena-frontend': { rules: frontendRules } },
    rules: Object.fromEntries(Object.keys(frontendRules).map(name => [`athena-frontend/${name}`, 'error'])),
  }
}
