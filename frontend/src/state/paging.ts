import { useCallback, useState } from 'react'

/**
 * Keyset paging over opaque cursors. The API only walks forward, so the cursors of the pages already seen are kept to go
 * back. The stack belongs to one `resetKey` (tenant + filters + page size): when it changes the walk restarts at page
 * one, in the same render, so no request is ever made with a cursor issued for different filters.
 */
const EMPTY: string[] = []

export function usePaging(resetKey: string) {
  const [state, setState] = useState<{ key: string; stack: string[] }>({ key: resetKey, stack: [] })
  if (state.key !== resetKey) {
    // Derived state: discard the old walk for good (not just hide it), so returning to an earlier set of filters
    // starts at page one instead of resurrecting a stale cursor.
    setState({ key: resetKey, stack: [] })
  }
  const stack = state.key === resetKey ? state.stack : EMPTY
  const cursor = stack.length > 0 ? stack[stack.length - 1] : undefined

  const next = useCallback(
    (nextCursor: string) => {
      setState({ key: resetKey, stack: [...stack, nextCursor] })
    },
    [resetKey, stack],
  )
  const previous = useCallback(() => {
    setState({ key: resetKey, stack: stack.slice(0, -1) })
  }, [resetKey, stack])
  const first = useCallback(() => {
    setState({ key: resetKey, stack: [] })
  }, [resetKey])

  return { cursor, page: stack.length + 1, isFirst: stack.length === 0, next, previous, first }
}
