import { useId, useState } from 'react'
import { useTenant, validateTenant } from '../state/tenant'
import { Button, INPUT } from './ui'

const CUSTOM = '__custom__'

/**
 * Tenant selection. This chooses which tenant's synthetic data the console reads: the API has no authentication, and
 * the header it receives is a scope, not an identity. The wording says so wherever the control appears.
 */
export function TenantSwitcher() {
  const { tenant, demoTenants, customTenants, select, configOrigin } = useTenant()
  const selectId = useId()
  const inputId = useId()
  const [entering, setEntering] = useState(false)
  const [draft, setDraft] = useState('')
  const [error, setError] = useState<string | null>(null)
  const known = [...demoTenants, ...customTenants]

  const apply = () => {
    const problem = select(draft)
    setError(problem)
    if (!problem) {
      setEntering(false)
      setDraft('')
    }
  }

  return (
    <div className="flex flex-wrap items-end gap-2">
      <div className="flex flex-col">
        <label htmlFor={selectId} className="text-[11px] font-medium text-ink-3">
          Tenant <span className="font-normal">(local demo scope, not a login)</span>
        </label>
        <select
          id={selectId}
          value={known.includes(tenant) ? tenant : ''}
          onChange={(e) => {
            if (e.target.value === CUSTOM) {
              setEntering(true)
            } else {
              setEntering(false)
              setError(null)
              select(e.target.value)
            }
          }}
          className="h-8 min-w-[10rem] rounded border border-line-strong bg-surface px-2 text-[13px]"
        >
          <optgroup label={configOrigin === 'gateway' ? 'Configured demo tenants' : 'Default demo tenants'}>
            {demoTenants.map((t) => (
              <option key={t} value={t}>
                {t}
              </option>
            ))}
          </optgroup>
          {customTenants.length > 0 ? (
            <optgroup label="Entered by you">
              {customTenants.map((t) => (
                <option key={t} value={t}>
                  {t}
                </option>
              ))}
            </optgroup>
          ) : null}
          <option value={CUSTOM}>Another tenant…</option>
        </select>
      </div>
      {entering ? (
        <form
          className="flex items-end gap-2"
          onSubmit={(e) => {
            e.preventDefault()
            apply()
          }}
        >
          <div className="flex flex-col">
            <label htmlFor={inputId} className="text-[11px] font-medium text-ink-3">
              Tenant id
            </label>
            <input
              id={inputId}
              value={draft}
              onChange={(e) => {
                setDraft(e.target.value)
                setError(validateTenant(e.target.value))
              }}
              autoComplete="off"
              spellCheck={false}
              aria-invalid={error !== null}
              aria-describedby={error ? `${inputId}-err` : undefined}
              placeholder="e.g. sim-t0001"
              className={`${INPUT} w-40`}
            />
          </div>
          <Button type="submit" variant="primary" disabled={validateTenant(draft) !== null}>
            Use
          </Button>
          <Button
            onClick={() => {
              setEntering(false)
              setError(null)
            }}
          >
            Cancel
          </Button>
          {error && draft !== '' ? (
            <p id={`${inputId}-err`} role="alert" className="basis-full text-[12px] text-danger">
              {error}
            </p>
          ) : null}
        </form>
      ) : null}
    </div>
  )
}
