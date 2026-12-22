/** Timestamps arrive as RFC 3339 in UTC. They are shown in UTC, from the string, so the viewer's zone never shifts them. */

const ISO = /^(\d{4}-\d{2}-\d{2})T(\d{2}:\d{2}:\d{2})(\.\d+)?(Z|[+-]\d{2}:\d{2})$/

export function formatTimestamp(value: string | null | undefined, withFraction = false): string | null {
  if (value == null) return null
  const m = ISO.exec(value)
  if (!m) return null
  if (m[4] !== 'Z') {
    const t = Date.parse(value)
    if (Number.isNaN(t)) return null
    return new Date(t).toISOString().replace('T', ' ').replace(/\.\d+Z$/, ' UTC')
  }
  const fraction = withFraction && m[3] ? m[3] : ''
  return `${m[1] ?? ''} ${m[2] ?? ''}${fraction} UTC`
}

export function formatDate(value: string | null | undefined): string | null {
  const t = formatTimestamp(value)
  return t === null ? null : t.slice(0, 10)
}

/** Duration between two instants, from the server's own `as_of` for ages, e.g. "3 m 12 s". Null if unparsable. */
export function durationBetween(fromIso: string | null | undefined, toIso: string | null | undefined): string | null {
  if (!fromIso || !toIso) return null
  const a = Date.parse(fromIso)
  const b = Date.parse(toIso)
  if (Number.isNaN(a) || Number.isNaN(b)) return null
  return humanSeconds(Math.max(0, Math.floor((b - a) / 1000)))
}

export function humanSeconds(total: number): string {
  if (total < 60) return `${total} s`
  const m = Math.floor(total / 60)
  const s = total % 60
  if (m < 60) return s === 0 ? `${m} m` : `${m} m ${s} s`
  const h = Math.floor(m / 60)
  const rm = m % 60
  if (h < 48) return rm === 0 ? `${h} h` : `${h} h ${rm} m`
  return `${Math.floor(h / 24)} d ${h % 24} h`
}

/** `datetime-local` value (no zone) -> RFC 3339 UTC, for the payment filters, which are stated to be UTC. */
export function localInputToUtc(value: string): string | null {
  const m = /^(\d{4}-\d{2}-\d{2})T(\d{2}:\d{2})(?::(\d{2}))?$/.exec(value)
  if (!m) return null
  return `${m[1] ?? ''}T${m[2] ?? ''}:${m[3] ?? '00'}Z`
}
