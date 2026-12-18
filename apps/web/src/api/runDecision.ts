export type RunDecision = string & { readonly __runDecision: unique symbol }

export function parseRunDecision(text: string): RunDecision {
  let parsed: unknown
  try {
    parsed = JSON.parse(text)
  } catch {
    throw new Error('Enter a valid JSON object.')
  }
  if (parsed === null || typeof parsed !== 'object' || Array.isArray(parsed)) {
    throw new Error('The decision must be a JSON object.')
  }
  // Preserve exact integer values when the HTTP request is serialized.
  return text.trim() as RunDecision
}
