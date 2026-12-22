import { useState, type ReactNode } from 'react'
import { Link } from 'react-router-dom'
import { isUuid } from '../lib/ids'
import { isMinor } from '../lib/money'
import { describeUnsafe, findUnsafeNumbers } from '../lib/unsafe-numbers'
import { Button, Money } from './ui'

function humanKey(k: string): string {
  const base = k.endsWith('_minor') ? k.slice(0, -'_minor'.length) : k
  const s = base.replaceAll('_', ' ')
  return s.charAt(0).toUpperCase() + s.slice(1)
}

function Value({ k, v, depth }: { k: string; v: unknown; depth: number }): ReactNode {
  if (v === null) return <span className="italic text-ink-3">null (not recorded)</span>
  if (typeof v === 'string') {
    if (k.endsWith('_minor')) return isMinor(v) ? <Money value={v} /> : <span className="text-danger">Invalid amount: <span className="mono">{JSON.stringify(v)}</span></span>
    if (k === 'invoice_id' && isUuid(v)) return <Link to={`/invoices/${v}`} className="mono break-all">{v}</Link>
    if (k === 'payment_id' && isUuid(v)) return <Link to={`/payments/${v}`} className="mono break-all">{v}</Link>
    return <span className="mono break-all">{v}</span>
  }
  if (typeof v === 'number') {
    // The API renders every *_minor member as a string; a bare number here is a count or a version, not an amount.
    const bad = findUnsafeNumbers(v)[0]
    if (bad || k.endsWith('_minor')) {
      return (
        <span className="text-danger">
          <span className="num">{bad ? bad.shown : String(v)}</span>{' '}
          <span className="text-[12px]">
            {bad ? `Unsafe number: ${describeUnsafe(bad.reason)}.` : 'Sent as a JSON number, not as an exact amount string, so it is not formatted as money.'}
          </span>
        </span>
      )
    }
    return <span className="num">{String(v)}</span>
  }
  if (typeof v === 'boolean') return <span>{v ? 'yes' : 'no'}</span>
  if (Array.isArray(v)) {
    if (v.length === 0) return <span className="italic text-ink-3">empty</span>
    return (
      <ul className="list-disc pl-5">
        {(v as unknown[]).map((x, i) => (
          <li key={i}><Value k={k} v={x} depth={depth + 1} /></li>
        ))}
      </ul>
    )
  }
  if (typeof v === 'object') return <Tree value={v as Record<string, unknown>} depth={depth + 1} />
  return <span className="mono">{JSON.stringify(v)}</span>
}

function Tree({ value, depth }: { value: Record<string, unknown>; depth: number }) {
  const keys = Object.keys(value)
  if (keys.length === 0) return <span className="italic text-ink-3">empty</span>
  return (
    <dl className={`grid grid-cols-[minmax(8rem,14rem)_1fr] gap-x-4 gap-y-1.5 ${depth > 0 ? 'rounded border border-line bg-surface px-3 py-2' : ''}`}>
      {keys.map((k) => (
        <div key={k} className="contents">
          <dt className="text-[12px] text-ink-3">{humanKey(k)}</dt>
          <dd className="min-w-0 text-[13px]"><Value k={k} v={value[k]} depth={depth} /></dd>
        </div>
      ))}
    </dl>
  )
}

/** Stored evidence of a review item: structured, with amounts exact, and the parsed document one click away. */
export function Evidence({ value, id }: { value: Record<string, unknown>; id: string }) {
  const [raw, setRaw] = useState(false)
  const unsafe = findUnsafeNumbers(value)
  return (
    <div>
      <div className="mb-2 flex items-center justify-between gap-3">
        <h3 className="text-[13px] font-semibold">Evidence</h3>
        <Button onClick={() => { setRaw((r) => !r) }} aria-expanded={raw} aria-controls={`${id}-raw`}>
          {raw ? 'Show structured' : 'Show parsed JSON'}
        </Button>
      </div>
      {unsafe.length > 0 ? (
        <div role="alert" className="mb-2 rounded border border-danger/40 bg-danger/5 px-3 py-2 text-[12.5px] text-danger" data-testid="unsafe-numbers">
          <p className="font-semibold">{unsafe.length === 1 ? 'One number' : `${unsafe.length} numbers`} in this evidence may not be exact.</p>
          <ul className="list-disc pl-5">
            {unsafe.map((u) => (
              <li key={u.path}><span className="mono">{u.path}</span>: {describeUnsafe(u.reason)} (the browser holds {u.shown}).</li>
            ))}
          </ul>
        </div>
      ) : null}
      {raw ? (
        <div id={`${id}-raw`}>
          <p className="mb-1 text-[12px] text-ink-3">
            This is the document as parsed by the browser and printed again, not the original bytes: key order is kept, but a
            number is whatever double the browser parsed. Amounts are exact because the API sends them as strings.
          </p>
          <pre className="mono max-h-80 overflow-auto rounded border border-line bg-sunken p-3 text-[12px]" tabIndex={0} role="region" aria-label="Parsed JSON, scrollable">{JSON.stringify(value, null, 2)}</pre>
        </div>
      ) : (
        <Tree value={value} depth={0} />
      )}
    </div>
  )
}
