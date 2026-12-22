import type { ReactNode } from 'react'
import { Link } from 'react-router-dom'
import { formatAmount, formatMinorUnits } from '../lib/money'

export type Tone = 'ok' | 'warn' | 'danger' | 'info' | 'neutral'

const TONE_CLASSES: Record<Tone, string> = {
  ok: 'bg-ok-soft text-ok',
  warn: 'bg-warn-soft text-warn',
  danger: 'bg-danger-soft text-danger',
  info: 'bg-info-soft text-info',
  neutral: 'bg-neutral-soft text-neutral',
}
const DOT_CLASSES: Record<Tone, string> = {
  ok: 'bg-bar-ok',
  warn: 'bg-bar-warn',
  danger: 'bg-bar-danger',
  info: 'bg-bar-info',
  neutral: 'bg-bar-neutral',
}
export const BAR_CLASSES = DOT_CLASSES

export function Badge({ tone, children }: { tone: Tone; children: ReactNode }) {
  return (
    <span className={`inline-flex items-center gap-1.5 whitespace-nowrap rounded px-2 py-0.5 text-[12px] font-medium ${TONE_CLASSES[tone]}`}>
      <span aria-hidden="true" className={`size-1.5 rounded-full ${DOT_CLASSES[tone]}`} />
      {children}
    </span>
  )
}

export function PageHeader({ title, description, actions }: { title: string; description?: ReactNode; actions?: ReactNode }) {
  return (
    <header className="mb-5 flex flex-wrap items-end justify-between gap-x-6 gap-y-3">
      <div className="min-w-0 max-w-3xl">
        <h1 className="text-[22px] leading-7">{title}</h1>
        {description ? <p className="mt-1 text-[13.5px] text-ink-2">{description}</p> : null}
      </div>
      {actions ? <div className="flex flex-wrap items-center gap-2">{actions}</div> : null}
    </header>
  )
}

export function Card({
  title,
  aside,
  children,
  className = '',
  id,
}: {
  title?: ReactNode
  aside?: ReactNode
  children: ReactNode
  className?: string
  id?: string
}) {
  const heading = id ? `${id}-h` : undefined
  return (
    <section aria-labelledby={heading} className={`rounded-md border border-line bg-surface ${className}`}>
      {title ? (
        <div className="flex flex-wrap items-center justify-between gap-2 border-b border-line px-4 py-2.5">
          <h2 id={heading} className="text-[13.5px] font-semibold">
            {title}
          </h2>
          {aside ? <div className="text-[12px] text-ink-3">{aside}</div> : null}
        </div>
      ) : null}
      {children}
    </section>
  )
}

/** An amount, exact. Anything that is not an integer string is shown as invalid, never repaired. */
export function Money({ value, currency = 'USD', strong = false }: { value: string | null | undefined; currency?: string; strong?: boolean }) {
  if (value === null || value === undefined) return <Absent kind="none" />
  const text = formatAmount(value, currency)
  if (text === null) {
    return (
      <span className="text-danger" title={`Not a valid amount: ${JSON.stringify(value)}`}>
        Invalid amount
      </span>
    )
  }
  return <span className={`num ${strong ? 'font-semibold' : ''}`}>{text}</span>
}

export type AbsentKind = 'none' | 'not-applicable' | 'unavailable'

/** The three different ways a figure can be missing: each says so, and none of them is a zero. */
export function Absent({ kind, reason }: { kind: AbsentKind; reason?: string | null }) {
  const label = kind === 'not-applicable' ? 'Not applicable' : kind === 'unavailable' ? 'Unavailable' : '—'
  const cls = kind === 'unavailable' ? 'text-warn' : 'text-ink-3'
  return (
    <span className={`${cls} ${kind === 'none' ? '' : 'italic'}`} title={reason ?? undefined}>
      {kind === 'none' ? (
        <>
          <span aria-hidden="true">—</span>
          <span className="sr-only">none</span>
        </>
      ) : (
        label
      )}
    </span>
  )
}

export function Mono({ children, title }: { children: ReactNode; title?: string }) {
  return (
    <span className="mono break-all" title={title}>
      {children}
    </span>
  )
}

const REF_ONE_LINE_MAX = 40

/** A reference pair "source / ref". */
export function Ref({ source, reference }: { source: string | null; reference: string | null }) {
  if (reference === null) return <Absent kind="none" />
  // A typical reference stays on one line (a hyphen is otherwise a break point and a squeezed column splits it into
  // "PAY-" / "A-0001"); only an unusually long pair is allowed to wrap, inside its own capped width.
  const long = (source?.length ?? 0) + reference.length > REF_ONE_LINE_MAX
  return (
    <span className={`mono ${long ? 'ref-long' : 'ref'}`}>
      {source ? <span className="text-ink-3">{source}/</span> : <span className="text-warn" title="No source: this reference is never matched">?/</span>}
      {reference}
    </span>
  )
}

export function ShortId({ id }: { id: string }) {
  return (
    <span className="mono text-ink-3" title={id}>
      {id.slice(0, 8)}…{id.slice(-4)}
    </span>
  )
}

export function Notice({
  tone,
  title,
  children,
  role,
  actions,
}: {
  tone: Tone
  title?: ReactNode
  children?: ReactNode
  role?: 'status' | 'alert'
  actions?: ReactNode
}) {
  const border = { ok: 'border-bar-ok', warn: 'border-bar-warn', danger: 'border-bar-danger', info: 'border-bar-info', neutral: 'border-line-strong' }[tone]
  return (
    <div role={role} className={`rounded-md border-l-4 ${border} ${TONE_CLASSES[tone]} px-4 py-3 text-[13.5px]`}>
      <div className="flex flex-wrap items-start justify-between gap-3">
        <div className="min-w-0">
          {title ? <p className="font-semibold">{title}</p> : null}
          {children ? <div className={title ? 'mt-0.5 text-ink' : 'text-ink'}>{children}</div> : null}
        </div>
        {actions}
      </div>
    </div>
  )
}

export function Skeleton({ rows = 5 }: { rows?: number }) {
  return (
    <div role="status" aria-live="polite" aria-busy="true" className="p-4">
      <span className="sr-only">Loading…</span>
      {Array.from({ length: rows }, (_, i) => (
        <div key={i} className="skeleton mb-2.5 h-4 rounded bg-sunken last:mb-0" style={{ width: `${92 - ((i * 13) % 40)}%` }} />
      ))}
    </div>
  )
}

export function EmptyState({ title, children, actions }: { title: string; children?: ReactNode; actions?: ReactNode }) {
  return (
    <div className="px-6 py-10 text-center">
      <p className="text-[14px] font-semibold">{title}</p>
      {children ? <div className="mx-auto mt-1 max-w-xl text-[13.5px] text-ink-2">{children}</div> : null}
      {actions ? <div className="mt-4 flex justify-center gap-2">{actions}</div> : null}
    </div>
  )
}

const BTN =
  'inline-flex items-center justify-center gap-1.5 rounded border px-3 py-1.5 text-[13px] font-medium disabled:cursor-not-allowed disabled:opacity-50'
export function Button({
  children,
  onClick,
  variant = 'secondary',
  disabled,
  type = 'button',
  ...rest
}: {
  children: ReactNode
  onClick?: (event: React.MouseEvent<HTMLButtonElement>) => void
  variant?: 'primary' | 'secondary'
  disabled?: boolean
  type?: 'button' | 'submit'
  'aria-label'?: string
  'aria-expanded'?: boolean
  'aria-controls'?: string
}) {
  const style =
    variant === 'primary'
      ? 'border-accent bg-accent text-white hover:bg-accent-strong'
      : 'border-line-strong bg-surface text-ink hover:bg-sunken'
  return (
    <button type={type} onClick={onClick} disabled={disabled} className={`${BTN} ${style}`} {...rest}>
      {children}
    </button>
  )
}

export function LinkButton({ to, children }: { to: string; children: ReactNode }) {
  return (
    <Link to={to} className={`${BTN} border-line-strong bg-surface text-ink no-underline hover:bg-sunken hover:text-ink`}>
      {children}
    </Link>
  )
}

export function Field({ label, htmlFor, hint, children, className = '' }: { label: string; htmlFor: string; hint?: string; children: ReactNode; className?: string }) {
  return (
    <div className={`flex min-w-[9rem] flex-col gap-1 ${className}`}>
      <label htmlFor={htmlFor} className="text-[12px] font-medium text-ink-2">
        {label}
      </label>
      {children}
      {hint ? <span className="text-[11.5px] text-ink-3">{hint}</span> : null}
    </div>
  )
}

export const INPUT =
  'h-8 w-full rounded border border-line-strong bg-surface px-2 text-[13px] placeholder:text-ink-3 focus-visible:outline-2'

export function KeyValue({ items }: { items: { label: string; value: ReactNode; hint?: string }[] }) {
  return (
    <dl className="grid grid-cols-1 gap-x-8 gap-y-3 p-4 sm:grid-cols-2 xl:grid-cols-3">
      {items.map((it) => (
        <div key={it.label} className="min-w-0">
          <dt className="text-[12px] text-ink-3">{it.label}</dt>
          <dd className="mt-0.5 text-[13.5px]">{it.value}</dd>
          {it.hint ? <dd className="mt-0.5 text-[11.5px] text-ink-3">{it.hint}</dd> : null}
        </div>
      ))}
    </dl>
  )
}

/** A headline figure. The exact integer of minor units is printed beneath, so nothing is hidden behind formatting. */
export function Stat({
  label,
  value,
  sub,
  raw,
  currency = 'USD',
}: {
  label: string
  value: ReactNode
  sub?: ReactNode
  raw?: string | null
  currency?: string
}) {
  const rawText = raw ? formatMinorUnits(raw) : null
  return (
    <div data-stat={label} className="min-w-0 rounded-md border border-line bg-surface px-4 py-3">
      <p className="text-[12px] font-medium text-ink-2">{label}</p>
      <p className="mt-1 text-[clamp(1.05rem,1.7vw,1.4rem)] font-semibold leading-tight [overflow-wrap:anywhere]">{value}</p>
      {rawText ? (
        <p className="mono mt-1 text-[11px] text-ink-3 [overflow-wrap:anywhere]">
          {rawText} minor units · {currency}
        </p>
      ) : null}
      {sub ? <p className="mt-1 text-[12px] text-ink-3">{sub}</p> : null}
    </div>
  )
}
