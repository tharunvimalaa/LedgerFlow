import { describe, expect, it } from 'vitest'
import { durationBetween, formatTimestamp, humanSeconds, localInputToUtc } from './time'

describe('timestamps', () => {
  it('shows UTC from the string, whatever the viewer zone', () => {
    expect(formatTimestamp('2026-01-05T09:30:01.100000Z')).toBe('2026-01-05 09:30:01 UTC')
    expect(formatTimestamp('2026-01-05T09:30:01.100000Z', true)).toBe('2026-01-05 09:30:01.100000 UTC')
    expect(formatTimestamp('2026-01-05T11:30:01+02:00')).toBe('2026-01-05 09:30:01 UTC')
  })
  it('does not invent a value for absent or malformed input', () => {
    expect(formatTimestamp(null)).toBeNull()
    expect(formatTimestamp('yesterday')).toBeNull()
  })
  it('computes ages against the server clock', () => {
    expect(durationBetween('2026-01-05T09:44:58.200000Z', '2026-01-05T09:45:00.512345Z')).toBe('2 s')
    expect(durationBetween('2026-01-05T09:00:00Z', '2026-01-05T10:03:12Z')).toBe('1 h 3 m')
    expect(durationBetween(null, '2026-01-05T10:03:12Z')).toBeNull()
    expect(humanSeconds(125)).toBe('2 m 5 s')
  })
  it('turns a datetime-local value into UTC', () => {
    expect(localInputToUtc('2026-01-05T09:30')).toBe('2026-01-05T09:30:00Z')
    expect(localInputToUtc('nope')).toBeNull()
  })
})
