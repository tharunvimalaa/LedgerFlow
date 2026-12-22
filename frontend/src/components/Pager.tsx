import { Button } from './ui'
import { ChevronIcon } from './icons'

export const PAGE_SIZES = [25, 50, 100] as const

export function Pager({
  page,
  isFirst,
  hasNext,
  onPrevious,
  onNext,
  count,
  fetching,
}: {
  page: number
  isFirst: boolean
  hasNext: boolean
  onPrevious: () => void
  onNext: () => void
  count: number
  fetching?: boolean
}) {
  return (
    <nav aria-label="Pagination" className="flex flex-wrap items-center justify-between gap-3 border-t border-line px-4 py-2.5 text-[12.5px] text-ink-2">
      <p aria-live="polite">
        Page <span className="num font-medium">{page}</span> · <span className="num">{count}</span> {count === 1 ? 'row' : 'rows'}
        {fetching ? ' · updating…' : ''}
        {!hasNext ? ' · last page' : ''}
      </p>
      <div className="flex gap-2">
        <Button onClick={onPrevious} disabled={isFirst} aria-label="Previous page">
          <ChevronIcon dir="left" /> Previous
        </Button>
        <Button onClick={onNext} disabled={!hasNext} aria-label="Next page">
          Next <ChevronIcon dir="right" />
        </Button>
      </div>
    </nav>
  )
}
