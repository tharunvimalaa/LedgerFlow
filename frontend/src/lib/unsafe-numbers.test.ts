import { describe, expect, it } from 'vitest'
import { findUnsafeNumbers } from './unsafe-numbers'

describe('findUnsafeNumbers', () => {
  it('accepts counts, versions, strings and nulls', () => {
    expect(findUnsafeNumbers({ version: 3, count: 0, amount_minor: '9223372036854775807', note: null, ok: true })).toEqual([])
    expect(findUnsafeNumbers({ n: Number.MAX_SAFE_INTEGER })).toEqual([])
  })

  it('flags integers from 2^53 up, with their path, however deep', () => {
    const parsed = JSON.parse('{"a":{"b":[1,9007199254740993]},"c":9223372036854775807}') as unknown
    const found = findUnsafeNumbers(parsed)
    expect(found.map((f) => f.path)).toEqual(['$.a.b[1]', '$.c'])
    expect(found.every((f) => f.reason === 'beyond-safe-integer')).toBe(true)
    // The shown value is what the browser holds, not what was sent (the send is unrecoverable once parsed).
    expect(found[0]?.shown).toBe('9007199254740992')
  })

  it('flags fractions and non-finite numbers', () => {
    expect(findUnsafeNumbers({ x: 1.5 })[0]?.reason).toBe('not-an-integer')
    expect(findUnsafeNumbers([Infinity])[0]?.reason).toBe('not-finite')
  })
})
