export function formatRawJson(raw: string): string {
  // Pretty-print raw JSON text without JSON.parse so large/exact decimals stay verbatim.
  let out = ''
  let indent = 0
  let inString = false
  let escaped = false
  for (let i = 0; i < raw.length; i += 1) {
    const ch = raw[i]
    if (inString) {
      out += ch
      if (escaped) {
        escaped = false
      } else if (ch === '\\') {
        escaped = true
      } else if (ch === '"') {
        inString = false
      }
      continue
    }
    if (ch === ' ' || ch === '\n' || ch === '\r' || ch === '\t') {
      continue
    }
    if (ch === '"') {
      inString = true
      out += ch
    } else if (ch === '{' || ch === '[') {
      const next = raw.slice(i + 1).trimStart()[0]
      if ((ch === '{' && next === '}') || (ch === '[' && next === ']')) {
        out += ch + next
        i = raw.indexOf(next, i + 1)
      } else {
        indent += 2
        out += `${ch}\n${' '.repeat(indent)}`
      }
    } else if (ch === '}' || ch === ']') {
      indent = Math.max(0, indent - 2)
      out += `\n${' '.repeat(indent)}${ch}`
    } else if (ch === ',') {
      out += `,\n${' '.repeat(indent)}`
    } else if (ch === ':') {
      out += ': '
    } else {
      out += ch
    }
  }
  return inString ? raw : out
}
