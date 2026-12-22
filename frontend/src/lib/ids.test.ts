import { describe, expect, it } from 'vitest'
import { isUuid, safeInternalPath } from './ids'

describe('ids', () => {
  it('accepts UUIDs only', () => {
    expect(isUuid('019b4a52-3c1e-7d2a-8f10-5a6b7c8d9e01')).toBe(true)
    expect(isUuid('019b4a52-3c1e-7d2a-8f10')).toBe(false)
    expect(isUuid('../../etc/passwd')).toBe(false)
  })
  it('only follows same-app paths', () => {
    expect(safeInternalPath('/payments/abc')).toBe('/payments/abc')
    expect(safeInternalPath('//evil.example')).toBeNull()
    expect(safeInternalPath('https://evil.example')).toBeNull()
    expect(safeInternalPath('/\\evil.example')).toBeNull()
    expect(safeInternalPath(null)).toBeNull()
  })
})
