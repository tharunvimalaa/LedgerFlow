import { useCallback } from 'react'
import { useSearchParams } from 'react-router-dom'
import { useTenant } from './tenant'
import { PAGE_SIZES } from '../components/Pager'

/**
 * Filters live in the URL, so a filtered view can be linked, reloaded and navigated with Back. `resetKey` combines the
 * tenant, every filter and the page size: paging restarts whenever any of them changes.
 */
export function useFilters(keys: readonly string[], defaults: Record<string, string> = {}) {
  const [search, setSearch] = useSearchParams()
  const { tenant } = useTenant()

  const values: Record<string, string> = {}
  for (const k of keys) values[k] = search.get(k) || defaults[k] || ''

  const rawLimit = Number(search.get('limit'))
  const limit = (PAGE_SIZES as readonly number[]).includes(rawLimit) ? rawLimit : 50

  const set = useCallback(
    (key: string, value: string) => {
      setSearch(
        (prev) => {
          const next = new URLSearchParams(prev)
          // An empty value removes the parameter, which restores the filter's default.
          if (value === '') next.delete(key)
          else next.set(key, value)
          return next
        },
        { replace: true },
      )
    },
    [setSearch],
  )
  const setLimit = useCallback(
    (n: number) => {
      setSearch(
        (prev) => {
          const next = new URLSearchParams(prev)
          next.set('limit', String(n))
          return next
        },
        { replace: true },
      )
    },
    [setSearch],
  )
  const clear = useCallback(() => {
    setSearch(
      (prev) => {
        const next = new URLSearchParams()
        const l = prev.get('limit')
        if (l) next.set('limit', l)
        return next
      },
      { replace: true },
    )
  }, [setSearch])

  const resetKey = `${tenant}|${JSON.stringify(values)}|${limit}`
  const active = keys.filter((k) => values[k] !== '' && values[k] !== (defaults[k] ?? '')).length
  return { values, set, limit, setLimit, clear, resetKey, active }
}
