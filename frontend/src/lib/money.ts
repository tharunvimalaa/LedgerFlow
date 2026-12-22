/**
 * Exact money handling (Stage 3C). The API sends every amount as a decimal string of integer minor units, and
 * dashboard totals may exceed 2^63. Nothing here converts an amount to `number`: parsing is a pattern check,
 * arithmetic is BigInt, and formatting is string manipulation, so no digit is ever rounded.
 */

const MINOR = /^-?(0|[1-9][0-9]*)$/

/** A signed decimal integer string, or null when the value is not one (never guessed or repaired). */
export function parseMinor(value: unknown): bigint | null {
  if (typeof value !== 'string' || !MINOR.test(value)) return null
  return BigInt(value)
}

export function isMinor(value: unknown): value is string {
  return typeof value === 'string' && MINOR.test(value)
}

function group(digits: string): string {
  // Groups of three from the right; works for any length.
  let out = ''
  for (let i = 0; i < digits.length; i++) {
    if (i > 0 && (digits.length - i) % 3 === 0) out += ','
    out += digits.charAt(i)
  }
  return out
}

/** "12500" -> "125.00", "-5" -> "-0.05" (two minor digits, the exponent of USD). Null when not an amount. */
export function formatMajor(minor: string): string | null {
  if (!MINOR.test(minor)) return null
  const negative = minor.startsWith('-')
  const digits = negative ? minor.slice(1) : minor
  const padded = digits.padStart(3, '0')
  const whole = padded.slice(0, -2)
  const cents = padded.slice(-2)
  return `${negative ? '-' : ''}${group(whole)}.${cents}`
}

/** "12,500" for a count of minor units: shown beside a figure that needs its exact integer form. */
export function formatMinorUnits(minor: string): string | null {
  if (!MINOR.test(minor)) return null
  const negative = minor.startsWith('-')
  return `${negative ? '-' : ''}${group(negative ? minor.slice(1) : minor)}`
}

/**
 * Display text of an amount. USD has two minor digits. A currency whose exponent this console does not know is
 * shown as its integer minor units, never as a guessed decimal.
 */
export function formatAmount(minor: string, currency: string): string | null {
  if (currency === 'USD') {
    const major = formatMajor(minor)
    if (major === null) return null
    return major.startsWith('-') ? `-$${major.slice(1)}` : `$${major}`
  }
  const units = formatMinorUnits(minor)
  return units === null ? null : `${units} ${currency} (minor units)`
}

export function sumMinor(values: readonly string[]): string | null {
  let total = 0n
  for (const v of values) {
    const n = parseMinor(v)
    if (n === null) return null
    total += n
  }
  return total.toString()
}

export function compareMinor(a: string, b: string): -1 | 0 | 1 | null {
  const x = parseMinor(a)
  const y = parseMinor(b)
  if (x === null || y === null) return null
  return x < y ? -1 : x > y ? 1 : 0
}

/**
 * part/whole as whole permille (0..1000), rounded down, for drawing bar widths only. It is a display proportion
 * computed with BigInt, never an amount, and it is clamped so an inconsistent input cannot overflow a bar.
 */
export function permille(part: string, whole: string): number | null {
  const p = parseMinor(part)
  const w = parseMinor(whole)
  if (p === null || w === null || w <= 0n || p < 0n) return null
  const r = (p * 1000n) / w
  return Number(r > 1000n ? 1000n : r)
}
