import { act, renderHook } from '@testing-library/react'
import { describe, expect, it } from 'vitest'
import { usePaging } from './paging'

describe('usePaging', () => {
  it('walks forward and back over opaque cursors', () => {
    const { result } = renderHook(() => usePaging('a'))
    expect(result.current.page).toBe(1)
    act(() => { result.current.next('c1') })
    act(() => { result.current.next('c2') })
    expect(result.current.cursor).toBe('c2')
    expect(result.current.page).toBe(3)
    act(() => { result.current.previous() })
    expect(result.current.cursor).toBe('c1')
  })

  it('restarts at page one when the filters or tenant change', () => {
    const { result, rerender } = renderHook(({ k }) => usePaging(k), { initialProps: { k: 'demo-a|{}' } })
    act(() => { result.current.next('c1') })
    rerender({ k: 'demo-b|{}' })
    expect(result.current.page).toBe(1)
    expect(result.current.cursor).toBeUndefined()
  })

  it('does not bring an old walk back when an earlier set of filters returns', () => {
    const { result, rerender } = renderHook(({ k }) => usePaging(k), { initialProps: { k: 'unfiltered' } })
    act(() => { result.current.next('c1') })
    expect(result.current.page).toBe(2)
    rerender({ k: 'status=PAID' })
    expect(result.current.page).toBe(1)
    rerender({ k: 'unfiltered' })
    expect(result.current.page).toBe(1)
    expect(result.current.cursor).toBeUndefined()
  })
})
