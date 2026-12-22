import type { ReactNode } from 'react'
import { BAR_CLASSES, type Tone } from './ui'

export interface Segment {
  key: string
  label: string
  value: number
  tone: Tone
  hint?: ReactNode
}

/**
 * A stacked bar of counts from one snapshot, with a legend that states every number (the colour is never the only
 * carrier of meaning). Widths are integer shares of the total; segments of zero are listed but not drawn.
 */
export function StackedCounts({ segments, label, empty }: { segments: Segment[]; label: string; empty: string }) {
  const total = segments.reduce((n, s) => n + s.value, 0)
  return (
    <div>
      {total === 0 ? (
        <p className="rounded bg-sunken px-3 py-2 text-[13px] text-ink-2">{empty}</p>
      ) : (
        <div role="img" aria-label={`${label}: ${segments.map((s) => `${s.label} ${s.value}`).join(', ')}`} className="flex h-3 overflow-hidden rounded-sm bg-sunken">
          {segments
            .filter((s) => s.value > 0)
            .map((s) => (
              <div key={s.key} className={BAR_CLASSES[s.tone]} style={{ width: `${(s.value / total) * 100}%` }} />
            ))}
        </div>
      )}
      <ul className="mt-3 grid grid-cols-1 gap-x-6 gap-y-1.5 text-[13px] sm:grid-cols-2">
        {segments.map((s) => (
          <li key={s.key} className="flex items-baseline justify-between gap-3">
            <span className="flex items-center gap-2">
              <span aria-hidden="true" className={`size-2.5 rounded-sm ${BAR_CLASSES[s.tone]}`} />
              {s.label}
            </span>
            <span className="num font-medium">{s.value}</span>
          </li>
        ))}
      </ul>
    </div>
  )
}

/** Two-part bar for money: filled share (integer permille from BigInt) against the whole. */
export function ShareBar({ permille, tone, label }: { permille: number | null; tone: Tone; label: string }) {
  if (permille === null) return <div className="h-2 rounded-sm bg-sunken" aria-label={`${label}: no share to draw`} role="img" />
  return (
    <div role="img" aria-label={`${label}: ${(permille / 10).toFixed(1)} percent`} className="h-2 overflow-hidden rounded-sm bg-sunken">
      <div className={`h-full ${BAR_CLASSES[tone]}`} style={{ width: `${permille / 10}%` }} />
    </div>
  )
}
