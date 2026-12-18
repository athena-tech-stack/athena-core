/** Limit Unicode code points, matching Rust string character limits (not UTF-16 units). */
export function limitTextCharacters(value: string, maximum: number): string {
  return Array.from(value).slice(0, maximum).join('')
}
