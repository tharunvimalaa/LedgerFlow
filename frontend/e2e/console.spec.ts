import type { Page } from '@playwright/test'
import { compose, expect, expectPage, grouped, idOf, manifest, MODE, openAs, selectTenant, test, usd } from './support'

const A = manifest.tenants['demo-a']
const B = manifest.tenants['demo-b']

const rows = (page: Page, table: string) => page.getByRole('table', { name: table }).locator('tbody tr')

async function refsOnAllPages(page: Page, table: string): Promise<string[]> {
  const seen: string[] = []
  for (let guard = 0; guard < 20; guard++) {
    const first = await rows(page, table).locator('td:first-child').allInnerTexts()
    seen.push(...first.map((t) => t.trim()))
    const next = page.getByRole('button', { name: 'Next page' })
    if (await next.isDisabled()) break
    const before = seen.length
    await next.click()
    await expectPage(page, guard + 2)
    await expect.poll(async () => (await rows(page, table).locator('td:first-child').first().innerText()).trim()).not.toBe(seen[before - 1])
  }
  return seen
}

test.describe('serving and security headers', () => {
  test('the gateway serves the console, deep links and security headers', async ({ page, request }) => {
    const root = await request.get('/')
    expect(root.status()).toBe(200)
    expect(root.headers()['content-type']).toContain('text/html')
    expect(root.headers()['content-security-policy']).toContain("default-src 'none'")
    expect(root.headers()['x-content-type-options']).toBe('nosniff')
    expect(root.headers()['cache-control']).toBe('no-store')
    // A deep link is answered with the console, and the console draws the screen.
    await openAs(page, 'demo-a', `/payments/${A.ids.payment_0003 ?? ''}`)
    await expect(page.getByRole('heading', { name: /PAY-A-0003/ })).toBeVisible()
    await page.reload()
    await expect(page.getByRole('heading', { name: /PAY-A-0003/ })).toBeVisible()
  })

  test('unknown and restricted paths are never answered with the console', async ({ request }) => {
    for (const path of ['/actuator/prometheus', '/actuator/env', '/nope', '/assets/missing.js', '/v1/unknown']) {
      const r = await request.get(path)
      expect(r.status(), path).toBe(404)
      expect(r.headers()['content-type'], path).not.toContain('text/html')
    }
  })
})

test.describe('overview', () => {
  test('shows exact totals beyond 64 bits, states and open exceptions for demo-a', async ({ page }) => {
    const o = A.oracle
    await openAs(page, 'demo-a', '/')
    const stat = (label: string) => page.locator(`[data-stat="${label}"]`)
    await expect(stat('Invoiced')).toContainText(usd(o.invoiced))
    await expect(stat('Invoiced')).toContainText(`${grouped(o.invoiced)} minor units`)
    await expect(stat('Reconciled (allocated to invoices)')).toContainText(usd(o.allocated))
    await expect(stat('Outstanding receivables')).toContainText(usd(o.outstanding))
    await expect(stat('Payments received')).toContainText(usd(o.received))
    await expect(stat('Applied to invoices')).toContainText(usd(o.applied))
    await expect(stat('Unapplied receipts')).toContainText(usd(o.unapplied))
    // The figures really are beyond the signed 64-bit range and the 2^53 float limit.
    expect(BigInt(o.invoiced)).toBeGreaterThan(9223372036854775807n)
    const states = page.getByRole('region', { name: 'Payment reconciliation states' })
    for (const [state, label] of [['RECONCILED', 'Reconciled'], ['NEEDS_REVIEW', 'Needs review'], ['AWAITING_INVOICE', 'Awaiting invoice'], ['PENDING_EVALUATION', 'Pending evaluation']] as const) {
      await expect(states.locator('li', { hasText: label })).toContainText(String(o.states[state] ?? 0))
    }
    await expect(page.getByTestId('open-exceptions')).toHaveText(String(o.open_exceptions))
  })


  test('an empty tenant shows real zeros and empty states, not errors', async ({ page }) => {
    await openAs(page, 'demo-empty', '/')
    await expect(page.getByText('Nothing recorded for this tenant yet')).toBeVisible()
    await page.getByRole('link', { name: 'Invoices', exact: true }).click()
    await expect(page.getByText('No invoices recorded for this tenant')).toBeVisible()
    await page.getByRole('link', { name: 'Payments', exact: true }).click()
    await expect(page.getByText('No payments recorded for this tenant')).toBeVisible()
    await page.getByRole('link', { name: 'Exceptions', exact: true }).click()
    await expect(page.getByText('No open exceptions')).toBeVisible()
    await page.getByRole('link', { name: 'System operations', exact: true }).click()
    await expect(page.getByTestId('backlog-total')).toHaveText('0')
  })

})

test.describe('invoices', () => {
  test('keyset pagination visits every invoice once; filters and tenant change restart at page 1', async ({ page }) => {
    await openAs(page, 'demo-a', '/invoices?limit=25')
    await expect(rows(page, 'Invoices')).toHaveCount(25)
    const all = await refsOnAllPages(page, 'Invoices')
    expect(all).toHaveLength(A.oracle.invoice_count)
    expect(new Set(all).size).toBe(A.oracle.invoice_count)

    await page.goto('/invoices?limit=25')
    await page.getByRole('button', { name: 'Next page' }).click()
    await expectPage(page, 2)
    await page.getByLabel('Status').selectOption('PAID')
    await expectPage(page, 1)
    await expect(page).toHaveURL(/status=PAID/)

    await page.getByRole('button', { name: /Clear filters/ }).click()
    await page.getByRole('button', { name: 'Next page' }).click()
    await expectPage(page, 2)
    await selectTenant(page, 'demo-b')
    await expectPage(page, 1)
    await expect(rows(page, 'Invoices').first()).toContainText('INV-B-0001')
  })

  test('search is exact: a full reference matches, a fragment does not', async ({ page }) => {
    await openAs(page, 'demo-a', '/invoices')
    const ref = page.getByLabel('Reference (exact)')
    await ref.fill('INV-A-0010')
    await ref.press('Enter')
    await expect(rows(page, 'Invoices')).toHaveCount(1)
    await ref.fill('INV-A-001')
    await ref.press('Enter')
    await expect(page.getByText('No invoice matches these filters')).toBeVisible()
    await expect(page.getByText('Exact matches only')).toBeVisible()
  })

  test('invoice detail: exact large amounts, timeline, and the journal drill-down', async ({ page }) => {
    const id = A.ids.invoice_big1 ?? ''
    await openAs(page, 'demo-a', `/invoices/${id}`)
    await expect(page.getByRole('heading', { name: 'billing/INV-A-BIG1' })).toBeVisible()
    const card = page.getByRole('region', { name: 'Invoice', exact: true })
    await expect(card).toContainText(usd('9223372036854775807'))
    await expect(card).toContainText('Not applicable') // no due date was set
    const timeline = page.getByRole('table', { name: 'Invoice timeline' })
    await expect(timeline).toContainText('Invoice issued')
    await expect(timeline).toContainText('Allocation')
    await timeline.getByRole('link').filter({ hasText: '…' }).first().click()
    await expect(page.getByRole('heading', { name: 'Journal', exact: true, level: 1 })).toBeVisible()
    await page.getByRole('link', { name: /Back to the record/ }).click()
    await expect(page).toHaveURL(new RegExp(`/invoices/${id}`))
  })

  test('the invoice that is 2^53 + 1 keeps its last digit', async ({ page }) => {
    await openAs(page, 'demo-a', '/invoices?external_ref=INV-A-2P53')
    await expect(rows(page, 'Invoices')).toHaveCount(1)
    await expect(rows(page, 'Invoices').first()).toContainText(usd('9007199254740993'))
  })
})

test.describe('payments', () => {
  test('filters, order and pagination', async ({ page }) => {
    await openAs(page, 'demo-a', '/payments?limit=25')
    const all = await refsOnAllPages(page, 'Payments')
    expect(all).toHaveLength(A.oracle.payment_count)
    expect(new Set(all).size).toBe(A.oracle.payment_count)

    await page.goto('/payments')
    await page.getByLabel('Reconciliation').selectOption('NEEDS_REVIEW')
    await expect(rows(page, 'Payments')).toHaveCount(A.oracle.states.NEEDS_REVIEW ?? 0)
    await page.getByRole('button', { name: /Clear filters/ }).click()
    await expect(rows(page, 'Payments')).toHaveCount(A.oracle.payment_count)

    // newest first by default, oldest first on request
    const first = async () => (await rows(page, 'Payments').first().locator('td').first().innerText()).trim()
    const newest = await first()
    await page.getByLabel('Order').selectOption('asc')
    await expect.poll(first).not.toBe(newest)
    await expect.poll(first).toContain('PAY-A-0001')
  })

  test('the time range is applied in UTC', async ({ page }) => {
    await openAs(page, 'demo-a', '/payments?occurred_from=2026-01-05T11:00&occurred_to=2026-01-05T11:10&order=asc')
    await expect(rows(page, 'Payments').first()).toBeVisible()
    const times = await rows(page, 'Payments').locator('td:nth-child(8)').allInnerTexts()
    expect(times.length).toBeGreaterThan(0)
    for (const t of times) {
      expect(t >= '2026-01-05 11:00:00 UTC' && t < '2026-01-05 11:10:00 UTC', t).toBe(true)
    }
  })

  test('payment detail: deliveries, allocations, timeline and delivery dialog', async ({ page }) => {
    await openAs(page, 'demo-a', `/payments/${A.ids.payment_0003 ?? ''}`)
    const timeline = page.getByRole('table', { name: 'Payment timeline' })
    await expect(timeline).toContainText('Allocation')
    await page.getByRole('tab', { name: /^Deliveries/ }).click()
    await expect(timeline).toContainText('Duplicate payment')
    await expect(timeline).not.toContainText('Allocation')
    await page.getByRole('tab', { name: /^Allocations/ }).click()
    await expect(timeline).toContainText('INV-A-0003')
    await page.getByRole('tab', { name: 'All', exact: true }).click()
    await page.getByRole('button', { name: /Delivery details for event .*again/ }).click()
    const dialog = page.getByRole('dialog', { name: 'Payment delivery' })
    await expect(dialog).toContainText('No financial effect')
    await expect(dialog).toContainText('Duplicate payment')
    await page.keyboard.press('Escape')
    await expect(dialog).toBeHidden()
  })
})

test.describe('exceptions', () => {
  test('read-only review queue with reasons, evidence and links', async ({ page }) => {
    await openAs(page, 'demo-a', '/exceptions')
    await expect(rows(page, 'Review queue')).toHaveCount(A.oracle.open_exceptions)
    await expect(page.getByText('Read-only', { exact: true })).toBeVisible()
    await expect(page.getByRole('button', { name: /resolve|approve|dismiss/i })).toHaveCount(0)

    await page.getByLabel('Reason').selectOption('OVERPAYMENT')
    await expect(rows(page, 'Review queue')).toHaveCount(1)
    await page.getByRole('button', { name: 'Show evidence' }).click()
    const evidence = page.locator('[id^="ev-"]').first()
    await expect(evidence).toContainText('Payment amount')
    await expect(evidence).toContainText('$250.00')
    await expect(evidence).toContainText('$150.00') // residual
    await page.getByRole('button', { name: 'Show parsed JSON' }).click()
    await expect(page.getByText('as parsed by the browser')).toBeVisible()
    await expect(page.locator('pre')).toContainText('"residual_minor": "15000"')
    await page.getByRole('link', { name: /billing\/INV-A-OVER/ }).click()
    await expect(rows(page, 'Invoices')).toHaveCount(1)

    await page.goto('/exceptions?status=RESOLVED')
    await expect(page.getByText('No exception matches these filters')).toBeVisible()
    await page.goto('/exceptions?reason=EVENT_ID_CONFLICT')
    await expect(rows(page, 'Review queue')).toHaveCount(1)
    await page.getByLabel('Reason').selectOption('')
    await expect(rows(page, 'Review queue')).toHaveCount(A.oracle.open_exceptions)
  })
})

test.describe('ledger explorer', () => {
  test('payment -> journal: lines, seal and exact totals', async ({ page }) => {
    await openAs(page, 'demo-a', '/ledger')
    await page.goto(`/ledger/payments/${A.ids.payment_big1 ?? ''}`)
    const table = page.getByRole('table', { name: 'Journals' })
    await expect(rows(page, 'Journals')).toHaveCount(2) // receipt, then allocation
    await expect(table).toContainText('Payment delivery')
    await expect(table).toContainText('Allocation')
    await table.getByRole('link').first().click()
    const lines = page.getByRole('table', { name: 'Journal lines' })
    await expect(lines).toContainText('CASH')
    await expect(lines).toContainText('UNAPPLIED_RECEIPTS')
    const big = usd('9223372036854775807')
    await expect(lines.locator('tfoot')).toContainText(big)
    await expect(page.getByLabel('Integrity checks').getByText('Pass')).toHaveCount(3)
    await expect(page.getByText('Sealed', { exact: true })).toBeVisible()
    await expect(page.locator('dt', { hasText: 'Sealed total' }).locator('..')).toContainText(big)
  })

})

test.describe('system operations', () => {
  test('shows the configuration of this stack without inventing figures', async ({ page }) => {
    await openAs(page, 'demo-a', '/operations')
    await expect(page.getByTestId('backlog-total')).toBeVisible()
    if (MODE === 'sync') {
      await expect(page.getByText('Synchronous', { exact: true })).toBeVisible()
      const outbox = page.getByRole('region', { name: 'Outbox' })
      await expect(outbox).toContainText('Not applicable in this configuration')
      await expect(outbox).not.toContainText('Pending')
      await expect(page.getByText('Recovery: not applicable')).toBeVisible()
    } else {
      await expect(page.getByText('Asynchronous', { exact: true })).toBeVisible()
      await expect(page.getByRole('region', { name: 'Outbox' })).toContainText('Published')
      await expect(page.getByTestId('unresolved')).toHaveText('0')
      await expect(page.getByText('No unresolved recovery work')).toBeVisible()
    }
    const unknown = page.getByRole('region', { name: 'What this console does not know' })
    await expect(unknown).toContainText('Throughput')
    await expect(unknown).toContainText('Unavailable')
    await expect(page.getByTestId('backlog-total')).toHaveText('0') // a real zero, not "not applicable"
  })

  async function withStatus(page: Page, edit: (s: Record<string, unknown>) => void) {
    await page.route('**/v1/processing/status', async (route) => {
      const real = (await (await route.fetch()).json()) as Record<string, unknown>
      edit(real)
      await route.fulfill({ json: real })
    })
  }

  test('alerts on unresolved recovery, not on historical parked counts', async ({ page }) => {
    const parked = (unresolved: number, recovered: number, byRecovery: Record<string, number>) => (s: Record<string, unknown>) => {
      s.parked_notifications = {
        availability: 'AVAILABLE', reason: null, parked_ever: unresolved + recovered, unresolved, recovered, by_recovery: byRecovery,
      }
    }
    await withStatus(page, parked(0, 5, { NOT_ENROLLED: 0, SCHEDULED: 0, LEASED: 0, RECOVERED: 5, MANUAL_REVIEW: 0 }))
    await openAs(page, 'demo-a', '/operations')
    await expect(page.getByRole('alert')).toHaveCount(0)
    await expect(page.getByText('No unresolved recovery work')).toBeVisible()
    await expect(page.getByText(/5 notifications were parked at some point/)).toBeVisible()
    await page.unroute('**/v1/processing/status')

    await withStatus(page, parked(2, 3, { NOT_ENROLLED: 1, SCHEDULED: 0, LEASED: 0, RECOVERED: 3, MANUAL_REVIEW: 1 }))
    await page.reload()
    await expect(page.getByRole('alert')).toContainText('2 parked notifications not yet recovered')
    await expect(page.getByTestId('unresolved')).toHaveText('2')
  })

  test('a reconciliation backlog is information, not an alarm', async ({ page }) => {
    await withStatus(page, (s) => {
      s.reconciliation_backlog = { availability: 'AVAILABLE', reason: null, pending_evaluation: 3, awaiting_resolvable_invoice: 1, total: 4, oldest_since: '2026-01-05T09:44:58.200000Z', waiting_for_invoice: 7 }
    })
    await openAs(page, 'demo-a', '/operations')
    await expect(page.getByText('4 payments waiting for a reconciliation attempt')).toBeVisible()
    await expect(page.getByRole('alert')).toHaveCount(0)
    await page.goto('/')
    await expect(page.getByText('4 payments still waiting for a reconciliation attempt')).toBeVisible()
  })
})

test.describe('errors, disconnects and recovery', () => {
  test.use({ tolerate: [/Failed to load resource/] })

  test('network failure, then a retry that works', async ({ page }) => {
    await page.route('**/v1/dashboard/summary', (r) => r.abort('connectionreset'))
    await openAs(page, 'demo-a', '/')
    await expect(page.getByRole('alert')).toContainText('cannot be reached', { timeout: 30_000 })
    await page.unroute('**/v1/dashboard/summary')
    await page.getByRole('button', { name: 'Try again' }).click()
    await expect(page.locator('[data-stat="Invoiced"]')).toContainText(usd(A.oracle.invoiced))
  })

  test('503 is shown as temporary, a 500 carries its error id', async ({ page }) => {
    await page.route('**/v1/invoices*', (r) => r.fulfill({
      status: 503, contentType: 'application/problem+json', headers: { 'Retry-After': '1' },
      body: JSON.stringify({ title: 'Service unavailable', status: 503, code: 'SERVICE_UNAVAILABLE', detail: 'x' }),
    }))
    await openAs(page, 'demo-a', '/invoices')
    await expect(page.getByRole('alert')).toContainText('temporarily unavailable', { timeout: 30_000 })
    await page.unroute('**/v1/invoices*')
    await page.route('**/v1/invoices*', (r) => r.fulfill({
      status: 500, contentType: 'application/problem+json',
      body: JSON.stringify({ title: 'Internal error', status: 500, code: 'INTERNAL_ERROR', detail: 'x', error_id: '3f1c0f6e-0000-4000-8000-000000000001' }),
    }))
    await page.getByRole('button', { name: 'Try again' }).click()
    await expect(page.getByRole('alert')).toContainText('3f1c0f6e-0000-4000-8000-000000000001', { timeout: 30_000 })
  })

  test('an invalid cursor offers the first page', async ({ page }) => {
    await page.route('**/v1/invoices*cursor=*', (r) => r.fulfill({
      status: 400, contentType: 'application/problem+json',
      body: JSON.stringify({ title: 'Bad request', status: 400, code: 'INVALID_CURSOR', detail: 'x' }),
    }))
    await openAs(page, 'demo-a', '/invoices?limit=25')
    await page.getByRole('button', { name: 'Next page' }).click()
    await expect(page.getByRole('alert')).toContainText('no longer valid')
    await page.unroute('**/v1/invoices*cursor=*')
    await page.getByRole('button', { name: 'Back to first page' }).click()
    await expectPage(page, 1)
    await expect(rows(page, 'Invoices')).toHaveCount(25)
  })

  test('evidence numbers the browser may have rounded are flagged, not shown as exact', async ({ page }) => {
    // The literal is spliced into the response text so that it reaches the browser exactly as an API could send it.
    await page.route('**/v1/exceptions*', async (route) => {
      const text = await (await route.fetch()).text()
      const patched = text.replace('"evidence":{', '"evidence":{"unsafe_count":9007199254740993,"ratio":1.5,')
      await route.fulfill({ contentType: 'application/json', body: patched })
    })
    await openAs(page, 'demo-a', '/exceptions?reason=OVERPAYMENT')
    await page.getByRole('button', { name: 'Show evidence' }).click()
    const flag = page.getByTestId('unsafe-numbers')
    await expect(flag).toContainText('2 numbers in this evidence may not be exact')
    await expect(flag).toContainText('$.unsafe_count')
    await expect(flag).toContainText('larger than 2^53')
    await expect(page.locator('[id^="ev-"]').first()).toContainText('Unsafe number')
    await expect(page.locator('[id^="ev-"]').first()).toContainText('$250.00') // exact string amounts are unaffected
  })

  test('money that is not an integer string is flagged, never repaired', async ({ page }) => {
    await page.route('**/v1/invoices*', async (route) => {
      const body = (await (await route.fetch()).json()) as { items: { amount_minor: string }[] }
      if (body.items[0]) body.items[0].amount_minor = '12.5'
      await route.fulfill({ json: body })
    })
    await openAs(page, 'demo-a', '/invoices?limit=25')
    await expect(rows(page, 'Invoices').first()).toContainText('Invalid amount')
  })

  test('pausing stops polling; resuming restarts it', async ({ page }) => {
    let calls = 0
    await page.route('**/v1/dashboard/summary', (r) => { calls++; return r.continue() })
    await openAs(page, 'demo-a', '/')
    await expect(page.locator('[data-stat="Invoiced"]')).toBeVisible()
    await page.getByRole('button', { name: 'Pause live updates' }).click()
    await expect(page.getByText('Live updates paused').first()).toBeVisible()
    const paused = calls
    // Returning to the tab and the network coming back are the other two automatic triggers; paused means none fire.
    await page.evaluate(() => {
      document.dispatchEvent(new Event('visibilitychange'))
      window.dispatchEvent(new Event('focus'))
      window.dispatchEvent(new Event('offline'))
      window.dispatchEvent(new Event('online'))
    })
    await page.waitForTimeout(13_000)
    expect(calls).toBe(paused)
    // A manual request still works while paused.
    await page.getByRole('button', { name: 'Refresh', exact: true }).click()
    await expect.poll(() => calls).toBe(paused + 1)
    await page.getByRole('button', { name: 'Resume live updates' }).click()
    await expect.poll(() => calls, { timeout: 20_000 }).toBeGreaterThan(paused + 1)
  })

  test('freshness is honest about views that do not refresh by themselves', async ({ page }) => {
    // A deep list page is labelled, does not poll, and Refresh re-reads exactly that page.
    let listCalls = 0
    await page.route('**/v1/invoices?*', (r) => { listCalls++; return r.continue() })
    await openAs(page, 'demo-a', '/invoices?limit=25')
    await expect(page.getByTestId('freshness').first()).toContainText('Live')
    await page.getByRole('button', { name: 'Next' }).click()
    await expectPage(page, 2)
    const fresh = page.getByTestId('freshness').first()
    await expect(fresh).toContainText('Not refreshed automatically')
    await expect(fresh).not.toContainText('Live')
    const before = listCalls
    await page.waitForTimeout(12_000)
    expect(listCalls).toBe(before)
    await page.getByRole('button', { name: 'Refresh', exact: true }).click()
    await expect.poll(() => listCalls).toBe(before + 1)
    await page.getByRole('button', { name: 'Previous' }).click()
    await expect(page.getByTestId('freshness').first()).toContainText('Live')

    // A posted journal never changes: labelled, no polling.
    let journalCalls = 0
    await page.route('**/v1/journals/*', (r) => { journalCalls++; return r.continue() })
    await page.goto(`/ledger/journals/${A.ids.receipt_journal_0003}`)
    await expect(page.getByRole('heading', { name: 'Lines' })).toBeVisible()
    await expect(page.getByTestId('freshness').first()).toContainText('Not refreshed automatically')
    await expect(page.getByTestId('freshness').first()).toContainText('never changes')
    const j = journalCalls
    await page.waitForTimeout(12_000)
    expect(journalCalls).toBe(j)
  })

  test('a timeline with several pages loaded stops refreshing itself, and Refresh from start re-reads page one', async ({ page }) => {
    // Two pages are staged by the route: the real first page with a next cursor, then the real page again as page two.
    const calls: (string | null)[] = []
    await page.route('**/v1/payments/*/timeline*', async (route) => {
      const url = new URL(route.request().url())
      const cursor = url.searchParams.get('cursor')
      calls.push(cursor)
      url.searchParams.delete('cursor')
      const real = await route.fetch({ url: url.toString() })
      const body = (await real.json()) as { next_cursor: string | null }
      body.next_cursor = cursor === null ? 'staged-cursor' : null
      await route.fulfill({ json: body })
    })
    const id = await idOf(page, 'demo-a', 'payments', 'PAY-A-0003')
    await openAs(page, 'demo-a', `/payments/${id}`)
    const status = page.getByTestId('timeline-status')
    await expect(status).toContainText('Live (first page)')
    // One page: it refreshes by itself.
    await expect.poll(() => calls.length, { timeout: 25_000 }).toBeGreaterThanOrEqual(2)
    await page.getByRole('button', { name: 'Load more entries' }).click()
    await expect(status).toContainText('2 pages loaded')
    await expect(status).toContainText('not refreshed automatically')
    await expect(status).toContainText('unbounded')
    const before = calls.length
    await page.evaluate(() => { document.dispatchEvent(new Event('visibilitychange')); window.dispatchEvent(new Event('focus')) })
    await page.waitForTimeout(13_000)
    expect(calls.length).toBe(before)
    await page.getByRole('button', { name: 'Refresh timeline from the first page' }).click()
    await expect(status).toContainText('Live (first page)')
    await expect.poll(() => calls.length).toBe(before + 1)
    expect(calls.at(-1)).toBeNull() // the refresh read the first page only
  })

  test('requests never overlap: a slow endpoint is not polled again until it answers', async ({ page }) => {
    let inFlight = 0
    let maxInFlight = 0
    await page.route('**/v1/dashboard/summary', async (r) => {
      inFlight++
      maxInFlight = Math.max(maxInFlight, inFlight)
      await new Promise((resolve) => setTimeout(resolve, 12_000)) // longer than the 10 s poll interval
      await r.continue()
      inFlight--
    })
    await openAs(page, 'demo-a', '/')
    await expect(page.locator('[data-stat="Invoiced"]')).toBeVisible({ timeout: 30_000 })
    await page.waitForTimeout(15_000)
    expect(maxInFlight).toBe(1)
  })

  test('a real outage keeps the last data, labels it stale, and recovers by itself', async ({ page }) => {
    test.setTimeout(180_000)
    await openAs(page, 'demo-a', '/')
    await expect(page.locator('[data-stat="Invoiced"]')).toContainText(usd(A.oracle.invoiced))
    compose('stop', '--timeout', '5', 'api')
    try {
      await expect(page.getByText('Showing the last data received')).toBeVisible({ timeout: 60_000 })
      await expect(page.locator('[data-stat="Invoiced"]')).toContainText(usd(A.oracle.invoiced)) // still there, labelled
      await expect(page.getByTestId('freshness').first()).toContainText('Stale')
    } finally {
      compose('start', 'api')
    }
    await expect(page.getByText('Showing the last data received')).toBeHidden({ timeout: 120_000 })
    await expect(page.getByTestId('freshness').first()).toContainText('Live')
  })
})

// These tests provoke 400/404 answers on purpose; the browser logs each as a console line, which is expected here.
test.describe('expected rejections', () => {
  test.use({ tolerate: [/Failed to load resource/] })

  test('tenant isolation: demo-b shows only its own figures and records', async ({ page }) => {
    const seen = new Set<string>()
    page.on('request', (r) => {
      if (r.url().includes('/v1/')) seen.add(`${new URL(r.url()).pathname}|${r.headers()['x-ledgerflow-tenant'] ?? ''}`)
    })
    await openAs(page, 'demo-a', '/')
    await expect(page.locator('[data-stat="Invoiced"]')).toContainText(usd(A.oracle.invoiced))
    await selectTenant(page, 'demo-b')
    await expect(page.locator('[data-stat="Invoiced"]')).toContainText(usd(B.oracle.invoiced))
    await expect(page.locator('[data-stat="Invoiced"]')).not.toContainText(usd(A.oracle.invoiced))
    await page.getByRole('link', { name: 'Invoices', exact: true }).click()
    await expect(rows(page, 'Invoices').first()).toContainText('INV-B-0001')
    await expect(page.getByRole('table', { name: 'Invoices' })).not.toContainText('INV-A-')
    // demo-b's payment names an invoice that exists only in demo-a: it must stay unmatched.
    await page.getByRole('link', { name: 'Payments', exact: true }).click()
    const xt = rows(page, 'Payments').filter({ hasText: 'PAY-B-XT' })
    await expect(xt).toContainText('Awaiting invoice')
    await expect(xt).toContainText('$0.00')
    // A demo-a record id opened under demo-b is not found, never shown.
    const idA = A.ids.payment_0003 ?? ''
    await page.goto(`/payments/${idA}`)
    await expect(page.getByText('Not found in this tenant').first()).toBeVisible()
    await expect(page.getByText('PAY-A-0003')).toHaveCount(0)
    // Every API call carried the tenant of the screen that made it (demo-a first, then demo-b).
    const tenants = new Set([...seen].map((s) => s.split('|')[1]))
    expect(tenants).toEqual(new Set(['demo-a', 'demo-b']))
  })

  test('tenant entry is validated, and an unknown tenant is reported as such', async ({ page }) => {
    await openAs(page, 'demo-a', '/')
    await page.getByLabel(/^Tenant/).selectOption({ label: 'Another tenant…' })
    const input = page.getByLabel('Tenant id')
    await input.fill('Bad_Tenant')
    await expect(page.getByRole('alert')).toContainText('lowercase')
    await expect(page.getByRole('button', { name: 'Use', exact: true })).toBeDisabled()
    await input.fill('no-such-tenant')
    await page.getByRole('button', { name: 'Use', exact: true }).click()
    await expect(page.getByTestId('active-tenant')).toHaveText('no-such-tenant')
    await expect(page.getByText('This tenant does not exist on this server')).toBeVisible()
    await selectTenant(page, 'demo-a')
    await expect(page.locator('[data-stat="Invoiced"]')).toContainText(usd(A.oracle.invoiced))
  })

  test('journal ids are validated and another tenant\'s journal is not found', async ({ page }) => {
    await openAs(page, 'demo-a', '/ledger')
    await page.getByLabel('Journal id').fill('not-a-uuid')
    await page.getByRole('button', { name: 'Open journal' }).click()
    await expect(page.getByRole('alert')).toContainText('UUID')
    // a real journal of demo-a, opened as demo-b
    const journalId = A.ids.receipt_journal_0003 ?? ''
    await page.goto(`/ledger/journals/${journalId}`)
    await expect(page.getByRole('heading', { name: 'Journal', exact: true, level: 1 })).toBeVisible()
    await expect(page.getByRole('table', { name: 'Journal lines' })).toBeVisible()
    await selectTenant(page, 'demo-b')
    await expect(page.getByText('Not found in this tenant').first()).toBeVisible()
  })
})

// Last on purpose: these tests add records to demo-a, which changes its totals for any test that runs after them.
test.describe('asynchronous reconciliation', () => {
  test('a payment waiting for an invoice reconciles on screen when the invoice arrives', async ({ page, request }) => {
    await openAs(page, 'demo-a', `/payments/${A.ids.payment_wait ?? ''}`)
    await expect(page.getByText('Waiting for an invoice')).toBeVisible()
    await expect(page.getByRole('heading', { name: /PAY-A-WAIT/ }).locator('..')).toContainText('Awaiting invoice')
    const issued = await request.post('/v1/invoices', {
      headers: { 'X-LedgerFlow-Tenant': 'demo-a' },
      data: { source: 'billing', external_ref: 'INV-A-FUTURE', amount_minor: '4242', currency: 'USD', issued_at: '2026-01-05T12:00:00Z' },
    })
    expect(issued.status()).toBe(201)
    // No reload: the page polls and moves to Reconciled by itself.
    await expect(page.getByRole('heading', { name: /PAY-A-WAIT/ }).locator('..')).toContainText('Reconciled', { timeout: 60_000 })
    await expect(page.getByText('Waiting for an invoice')).toBeHidden()
    await expect(page.getByRole('table', { name: 'Payment timeline' })).toContainText('Allocation')
    const id = await idOf(page, 'demo-a', 'invoices', 'INV-A-FUTURE')
    expect(id).toBeTruthy()
  })

  test('pending work is shown as in flight, then drains while the page is open', async ({ page, request }) => {
    test.skip(MODE !== 'distributed', 'needs asynchronous processing')
    test.setTimeout(240_000)
    const workers = ['reconciliation-worker', 'recovery-sweeper', 'recovery-worker']
    compose('stop', '--timeout', '10', ...workers)
    try {
      const body = {
        event_id: 'evt-PAY-A-PEND', schema_version: 1, type: 'payment.received', source: 'ledgersim', payment_ref: 'PAY-A-PEND',
        invoice_source: 'billing', invoice_ref: 'INV-A-2P53', amount_minor: '9007199254740993', currency: 'USD', occurred_at: '2026-01-06T12:00:00Z',
      }
      const r = await request.post('/v1/payment-events', { headers: { 'X-LedgerFlow-Tenant': 'demo-a' }, data: body })
      expect(r.status()).toBe(202)
      const id = await idOf(page, 'demo-a', 'payments', 'PAY-A-PEND')

      await openAs(page, 'demo-a', `/payments/${id}`)
      await expect(page.getByText('Reconciliation is still in progress')).toBeVisible()
      await expect(page.getByRole('heading', { name: /PAY-A-PEND/ }).locator('..')).toContainText('Pending evaluation')

      await page.getByRole('link', { name: 'System operations' }).click()
      await expect(page.getByText(/payments? waiting for a reconciliation attempt/)).toBeVisible({ timeout: 30_000 })
      await expect(page.getByRole('alert')).toHaveCount(0) // in flight is not an alarm
      await expect(page.getByTestId('backlog-total')).not.toHaveText('0')
      await page.goBack()
      await expect(page.getByText('Reconciliation is still in progress')).toBeVisible()
    } finally {
      compose('start', ...workers)
    }
    await expect(page.getByRole('heading', { name: /PAY-A-PEND/ }).locator('..')).toContainText('Reconciled', { timeout: 120_000 })
    await expect(page.getByText('Reconciliation is still in progress')).toBeHidden()
    await page.getByRole('link', { name: 'System operations' }).click()
    await expect(page.getByTestId('backlog-total')).toHaveText('0', { timeout: 60_000 })
    await expect(page.getByTestId('unresolved')).toHaveText('0')
  })
})
