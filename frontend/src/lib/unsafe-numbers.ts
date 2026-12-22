/**
 * The browser parses JSON numbers into IEEE doubles, which are exact only for integers up to 2^53 - 1. The API sends
 * every money member as a string, so a bare JSON number in evidence is a count or a version; but evidence is stored
 * free-form, so any number that could have been rounded on its way in is found here and flagged rather than shown as
 * if it were exact. (Once parsed, the original digits are gone: 9007199254740993 and 9007199254740992 are the same
 * double, so every integer from 2^53 up is treated as possibly rounded.)
 */
export interface UnsafeNumber {
  path: string
  /** What the browser holds, as text. Not necessarily what was sent. */
  shown: string
  reason: 'beyond-safe-integer' | 'not-an-integer' | 'not-finite'
}

export function findUnsafeNumbers(value: unknown, path = '$', out: UnsafeNumber[] = []): UnsafeNumber[] {
  if (typeof value === 'number') {
    if (!Number.isFinite(value)) out.push({ path, shown: String(value), reason: 'not-finite' })
    else if (!Number.isInteger(value)) out.push({ path, shown: String(value), reason: 'not-an-integer' })
    else if (!Number.isSafeInteger(value)) out.push({ path, shown: BigInt(value).toString(), reason: 'beyond-safe-integer' })
  } else if (Array.isArray(value)) {
    value.forEach((v, i) => findUnsafeNumbers(v, `${path}[${i}]`, out))
  } else if (value !== null && typeof value === 'object') {
    for (const [k, v] of Object.entries(value)) findUnsafeNumbers(v, `${path}.${k}`, out)
  }
  return out
}

export function describeUnsafe(u: UnsafeNumber['reason']): string {
  switch (u) {
    case 'beyond-safe-integer':
      return 'larger than 2^53, so the browser may have rounded it'
    case 'not-an-integer':
      return 'not a whole number; the console only shows what the browser parsed'
    case 'not-finite':
      return 'not a finite number'
  }
}
