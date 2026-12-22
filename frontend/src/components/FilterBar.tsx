import { useId, type ReactNode } from 'react'
import { PAGE_SIZES } from './Pager'
import { Button, Field, INPUT } from './ui'

export function SelectFilter({
  label,
  value,
  onChange,
  options,
  anyLabel = 'Any',
}: {
  label: string
  value: string
  onChange: (v: string) => void
  options: readonly { value: string; label: string }[]
  anyLabel?: string | null
}) {
  const id = useId()
  return (
    <Field label={label} htmlFor={id}>
      <select id={id} value={value} onChange={(e) => { onChange(e.target.value) }} className={INPUT}>
        {anyLabel === null ? null : <option value="">{anyLabel}</option>}
        {options.map((o) => (
          <option key={o.value} value={o.value}>
            {o.label}
          </option>
        ))}
      </select>
    </Field>
  )
}

/** Commits on blur or Enter, so typing does not fire a request per keystroke. */
export function TextFilter({
  label,
  value,
  onCommit,
  placeholder,
  hint,
  type = 'text',
}: {
  label: string
  value: string
  onCommit: (v: string) => void
  placeholder?: string
  hint?: string
  type?: 'text' | 'datetime-local'
}) {
  const id = useId()
  return (
    <Field label={label} htmlFor={id} {...(hint ? { hint } : {})}>
      <input
        key={value /* re-seed the field when the URL changes (clear, back) */}
        id={id}
        type={type}
        defaultValue={value}
        placeholder={placeholder}
        autoComplete="off"
        spellCheck={false}
        onBlur={(e) => {
          if (e.target.value.trim() !== value) onCommit(e.target.value.trim())
        }}
        onKeyDown={(e) => {
          if (e.key === 'Enter') onCommit((e.target as HTMLInputElement).value.trim())
        }}
        className={INPUT}
      />
    </Field>
  )
}

export function FilterBar({
  children,
  active,
  onClear,
  limit,
  onLimit,
  label,
}: {
  children: ReactNode
  active: number
  onClear: () => void
  limit: number
  onLimit: (n: number) => void
  label: string
}) {
  const id = useId()
  return (
    <form
      role="search"
      aria-label={label}
      onSubmit={(e) => {
        e.preventDefault()
      }}
      className="flex flex-wrap items-end gap-x-3 gap-y-3 border-b border-line px-4 py-3"
    >
      {children}
      <Field label="Rows per page" htmlFor={id}>
        <select
          id={id}
          value={limit}
          onChange={(e) => {
            onLimit(Number(e.target.value))
          }}
          className={`${INPUT} w-24`}
        >
          {PAGE_SIZES.map((n) => (
            <option key={n} value={n}>
              {n}
            </option>
          ))}
        </select>
      </Field>
      <Button onClick={onClear} disabled={active === 0}>
        Clear filters{active > 0 ? ` (${active})` : ''}
      </Button>
    </form>
  )
}
