export function formatRunTitle(
  runNumber: number,
  name: string | null | undefined,
): string {
  const normalizedName = name?.trim()
  return `#${runNumber} · ${normalizedName || 'Run'}`
}
