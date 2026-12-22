import { describe, expect, it } from 'vitest'
import { compareMinor, formatAmount, formatMajor, parseMinor, permille, sumMinor } from './money'

describe('exact money', () => {
  it('formats beyond 2^53 and 2^63 without losing a digit', () => {
    expect(formatAmount('9007199254740993', 'USD')).toBe('$90,071,992,547,409.93')
    expect(formatAmount('9223372036854775807', 'USD')).toBe('$92,233,720,368,547,758.07')
    // A dashboard total beyond the signed 64-bit range (the API computes sums as numeric).
    expect(formatAmount('18446744073709551615000', 'USD')).toBe('$184,467,440,737,095,516,150.00')
    expect(Number('9007199254740993')).not.toBe(9007199254740993n) // the float path would have been wrong
  })

  it('pads small and negative values', () => {
    expect(formatMajor('0')).toBe('0.00')
    expect(formatMajor('5')).toBe('0.05')
    expect(formatMajor('99')).toBe('0.99')
    expect(formatMajor('100')).toBe('1.00')
    expect(formatMajor('-5')).toBe('-0.05')
    expect(formatAmount('-125000', 'USD')).toBe('-$1,250.00')
  })

  it('refuses anything that is not a signed integer string', () => {
    for (const bad of ['', '1.5', '1e3', '01', '+5', ' 5', '5 ', '-', '--1', '0x10', 'NaN', '１２']) {
      expect(parseMinor(bad)).toBeNull()
      expect(formatAmount(bad, 'USD')).toBeNull()
    }
    expect(parseMinor(12)).toBeNull()
    expect(parseMinor(null)).toBeNull()
    expect(parseMinor('-0')).toBe(0n) // "-0" matches the API's pattern; it is zero
  })

  it('does not guess the exponent of an unknown currency', () => {
    expect(formatAmount('12500', 'XYZ')).toBe('12,500 XYZ (minor units)')
  })

  it('adds and compares exactly', () => {
    expect(sumMinor(['9223372036854775807', '9223372036854775807'])).toBe('18446744073709551614')
    expect(sumMinor(['1', 'x'])).toBeNull()
    expect(compareMinor('9007199254740993', '9007199254740992')).toBe(1)
    expect(compareMinor('1', 'x')).toBeNull()
  })

  it('draws proportions from integers', () => {
    expect(permille('1', '3')).toBe(333)
    expect(permille('9223372036854775807', '9223372036854775807')).toBe(1000)
    expect(permille('5', '0')).toBeNull()
    expect(permille('10', '5')).toBe(1000) // clamped
    expect(permille('9223372036854775806', '9223372036854775807')).toBe(999)
  })
})
