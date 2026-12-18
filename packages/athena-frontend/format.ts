export interface FormatCurrencyOptions {
  decimals?: number
  empty?: string
}

export function formatCurrency(
  usd: number | null | undefined,
  options: FormatCurrencyOptions = {},
): string {
  const { decimals = 2, empty = '—' } = options
  if (usd == null) return empty
  return `$${Number(usd).toFixed(decimals)}`
}

export function formatTokens(count: number): string {
  if (count >= 1_000_000) return `${(count / 1_000_000).toFixed(1)}M`
  if (count >= 1_000) return `${(count / 1_000).toFixed(1)}K`
  return count.toLocaleString()
}

export interface FormatBytesOptions {
  /** 'standard' uses KB/MB/GB/TB; 'iec' uses KiB/MiB/GiB/TiB with compact integer formatting. */
  units?: 'standard' | 'iec'
  /** Decimal places for MB/GB/TB in standard mode (KB uses 1 decimal; >=10 GB uses 0 when omitted). */
  decimals?: number
  empty?: string
}

export function formatBytes(
  bytes: number | null | undefined,
  options: FormatBytesOptions = {},
): string {
  const { units = 'standard', decimals, empty = '-' } = options
  if (bytes == null) return empty
  if (bytes < 1024) return `${bytes} B`

  if (units === 'iec') {
    const iecUnits = ['KiB', 'MiB', 'GiB', 'TiB']
    let value = bytes / 1024
    let unitIndex = 0
    while (value >= 1024 && unitIndex < iecUnits.length - 1) {
      value /= 1024
      unitIndex += 1
    }
    const precision = value >= 10 || Number.isInteger(value) ? 0 : 1
    return `${value.toFixed(precision)} ${iecUnits[unitIndex]}`
  }

  if (bytes < 1024 ** 2) return `${(bytes / 1024).toFixed(1)} KB`
  if (bytes < 1024 ** 3) return `${(bytes / 1024 ** 2).toFixed(decimals ?? 1)} MB`
  if (bytes < 1024 ** 4) {
    const gb = bytes / 1024 ** 3
    const precision = decimals ?? (gb >= 10 ? 0 : 1)
    return `${gb.toFixed(precision)} GB`
  }
  return `${(bytes / 1024 ** 4).toFixed(decimals ?? 2)} TB`
}
