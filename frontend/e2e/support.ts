import { test as base, expect, type Page } from '@playwright/test'
import { execFileSync } from 'node:child_process'
import { readFileSync } from 'node:fs'

export interface Oracle {
  invoice_count: number
  invoiced: string
  allocated: string
  outstanding: string
  payment_count: number
  received: string
  unapplied: string
  applied: string
  states: Record<string, number>
  open_exceptions: number
  open_by_reason: Record<string, number>
}
export interface Manifest {
  tenants: {
    'demo-a': { oracle: Oracle; ids: Record<string, string> }
    'demo-b': { oracle: Oracle }
    'demo-empty': { oracle: Oracle }
  }
}

const manifestPath = process.env.LEDGERFLOW_E2E_MANIFEST
export const manifest: Manifest = manifestPath
  ? (JSON.parse(readFileSync(manifestPath, 'utf8')) as Manifest)
  : ({ tenants: {} } as unknown as Manifest)
export const MODE = process.env.LEDGERFLOW_E2E_MODE ?? 'sync'
export const SHOTS = process.env.LEDGERFLOW_E2E_SHOTS

/**
 * Independent of the app's own formatter on purpose: BigInt's locale formatting is exact for any size. Dollars with
 * two minor digits and thousands separators.
 */
export function usd(minor: string): string {
  const n = BigInt(minor)
  const abs = n < 0n ? -n : n
  const whole = (abs / 100n).toLocaleString('en-US')
  const cents = (abs % 100n).toString().padStart(2, '0')
  return `${n < 0n ? '-' : ''}$${whole}.${cents}`
}

export const grouped = (minor: string): string => BigInt(minor).toLocaleString('en-US')

/** Every test fails on a console error, an uncaught exception or a CSP violation: the gateway's policy is under test. */
export const test = base.extend<{ problems: string[]; tolerate: RegExp[] }>({
  // Tests that inject faults on purpose list the browser's own "Failed to load resource" lines they expect.
  tolerate: [[], { option: true }],
  problems: [
    async ({ page, tolerate }, use) => {
      const problems: string[] = []
      page.on('console', (m) => {
        if (m.type() === 'error') problems.push(`console: ${m.text()} ${m.location().url}`)
      })
      page.on('pageerror', (e) => problems.push(`pageerror: ${e.message}`))
      await use(problems)
      const unexpected = problems.filter((p) => !tolerate.some((re) => re.test(p)))
      expect(unexpected, 'browser console errors, uncaught exceptions or CSP violations').toEqual([])
    },
    { auto: true },
  ],
})
export { expect }

/** The pager states the page number; text is split across elements, so read the navigation as a whole. */
export async function expectPage(page: Page, n: number): Promise<void> {
  await expect(page.getByRole('navigation', { name: 'Pagination' })).toContainText(`Page ${n}`)
}

export async function selectTenant(page: Page, tenant: string): Promise<void> {
  await page.getByLabel(/^Tenant/).selectOption(tenant)
  await expect(page.getByTestId('active-tenant')).toHaveText(tenant)
}

/** One record's id by exact reference, read through the API (read-only), so a spec needs no database access. */
export async function idOf(page: Page, tenant: string, kind: 'invoices' | 'payments', reference: string): Promise<string> {
  const param = kind === 'invoices' ? 'external_ref' : 'payment_ref'
  const r = await page.request.get(`/v1/${kind}?${param}=${encodeURIComponent(reference)}`, { headers: { 'X-LedgerFlow-Tenant': tenant } })
  const body = (await r.json()) as { items: { id: string }[] }
  const first = body.items[0]
  if (!first) throw new Error(`${kind} ${reference} not found in ${tenant}`)
  return first.id
}

export async function openAs(page: Page, tenant: string, path: string): Promise<void> {
  // Once per tab: later navigations must keep whatever tenant the test selected since.
  await page.addInitScript((t) => {
    if (!window.sessionStorage.getItem('e2e-seeded')) {
      window.sessionStorage.setItem('e2e-seeded', '1')
      window.localStorage.setItem('ledgerflow.tenant', t)
    }
  }, tenant)
  await page.goto(path)
}

/** Run docker compose against the disposable stack under test (the same project, env file and files). */
export function compose(...args: string[]): string {
  const base = JSON.parse(process.env.LEDGERFLOW_E2E_COMPOSE ?? '[]') as string[]
  const env = JSON.parse(process.env.LEDGERFLOW_E2E_COMPOSE_ENV ?? '{}') as Record<string, string>
  if (base.length === 0 || !base.some((a) => a.startsWith('ledgerflow-st-'))) throw new Error('no test stack to control')
  return execFileSync(base[0] ?? 'docker', [...base.slice(1), ...args], { env: { ...env, PATH: process.env.PATH ?? '' }, encoding: 'utf8', timeout: 120_000 })
}
