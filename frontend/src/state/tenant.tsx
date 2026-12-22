import { createContext, useCallback, useContext, useMemo, useState, type ReactNode } from 'react'
import { useQuery } from '@tanstack/react-query'
import { TENANT_PATTERN } from '../api/client'

export const FALLBACK_TENANTS = ['demo-a', 'demo-b'] as const
const STORAGE_TENANT = 'ledgerflow.tenant'
const STORAGE_CUSTOM = 'ledgerflow.customTenants'

export function validateTenant(value: string): string | null {
  const v = value.trim()
  if (v === '') return 'Enter a tenant id.'
  if (v.length > 63) return 'A tenant id has at most 63 characters.'
  if (!TENANT_PATTERN.test(v)) return 'Use lowercase letters, digits and hyphens, starting with a letter or digit.'
  return null
}

interface UiConfig {
  tenants: string[]
  /** Where the list came from: the gateway's generated file, or the built-in default when it could not be read. */
  origin: 'gateway' | 'default'
}

async function loadUiConfig(signal: AbortSignal): Promise<UiConfig> {
  try {
    const r = await fetch('/ui-config.json', { cache: 'no-store', signal })
    if (!r.ok) return { tenants: [...FALLBACK_TENANTS], origin: 'default' }
    const j = (await r.json()) as { demo_tenants?: unknown }
    const list = Array.isArray(j.demo_tenants)
      ? j.demo_tenants.filter((t): t is string => typeof t === 'string' && validateTenant(t) === null)
      : []
    // An empty list is a statement too: the gateway was told to configure no demo tenants.
    return Array.isArray(j.demo_tenants) ? { tenants: list, origin: 'gateway' } : { tenants: [...FALLBACK_TENANTS], origin: 'default' }
  } catch (e) {
    if (signal.aborted) throw e
    return { tenants: [...FALLBACK_TENANTS], origin: 'default' }
  }
}

function readCustom(): string[] {
  try {
    const raw = window.localStorage.getItem(STORAGE_CUSTOM)
    const parsed = raw ? (JSON.parse(raw) as unknown) : []
    return Array.isArray(parsed) ? parsed.filter((t): t is string => typeof t === 'string' && validateTenant(t) === null) : []
  } catch {
    return []
  }
}

interface TenantValue {
  tenant: string
  demoTenants: string[]
  customTenants: string[]
  configOrigin: UiConfig['origin']
  select: (tenant: string) => string | null
}

const Ctx = createContext<TenantValue | null>(null)

export function TenantProvider({ children }: { children: ReactNode }) {
  const config = useQuery({ queryKey: ['ui-config'], queryFn: ({ signal }) => loadUiConfig(signal), staleTime: Infinity })
  const demo = useMemo(() => config.data?.tenants ?? [...FALLBACK_TENANTS], [config.data])
  const [custom, setCustom] = useState<string[]>(readCustom)
  const [selected, setSelected] = useState<string | null>(() => {
    const stored = window.localStorage.getItem(STORAGE_TENANT)
    return stored && validateTenant(stored) === null ? stored : null
  })
  const tenant = selected ?? demo[0] ?? FALLBACK_TENANTS[0]

  const select = useCallback((value: string): string | null => {
    const v = value.trim()
    const problem = validateTenant(v)
    if (problem) return problem
    setSelected(v)
    window.localStorage.setItem(STORAGE_TENANT, v)
    if (!demo.includes(v)) {
      setCustom((prev) => {
        if (prev.includes(v)) return prev
        const next = [...prev, v].slice(-8)
        window.localStorage.setItem(STORAGE_CUSTOM, JSON.stringify(next))
        return next
      })
    }
    return null
  }, [demo])

  const value = useMemo<TenantValue>(
    () => ({
      tenant,
      demoTenants: demo,
      customTenants: custom.filter((c) => !demo.includes(c)),
      configOrigin: config.data?.origin ?? 'default',
      select,
    }),
    [tenant, demo, custom, config.data?.origin, select],
  )
  return <Ctx.Provider value={value}>{children}</Ctx.Provider>
}

export function useTenant(): TenantValue {
  const v = useContext(Ctx)
  if (!v) throw new Error('useTenant outside TenantProvider')
  return v
}
