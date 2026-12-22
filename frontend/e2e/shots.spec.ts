import { mkdirSync } from 'node:fs'
import { join } from 'node:path'
import { expect, idOf, MODE, openAs, SHOTS, test } from './support'

// Screenshots for review, written only when uitest.py is run with --screens. Each page is waited to a settled state first.
// They are publication images, kept small on purpose: JPEG, and long lists are cut after the first screens (the full
// table is exercised by the tests, not by a picture). The synchronous stack gets the full set; the distributed stack gets
// the screens where its mode differs or matters (overview, a payment, the exceptions queue, operations).
// The seed deliberately holds oversized amounts (up to 2^63-1) to test exactness, so these pictures show them too;
// realistic business-looking data for presentation screenshots is planned for Stage 3E.
test.skip(!SHOTS, 'screenshots are written only with --screens')

test('screenshots of every screen', async ({ page }, info) => {
  const dir = SHOTS ?? ''
  mkdirSync(dir, { recursive: true })
  const w = info.project.name
  const distributed = MODE === 'distributed'
  const KEEP_DISTRIBUTED = ['01-overview', '05-payment-detail', '06-exceptions', '10-operations']
  const shot = async (name: string, maxHeight = 2200) => {
    if (distributed && !KEEP_DISTRIBUTED.includes(name)) return
    await page.waitForTimeout(400)
    const height = await page.evaluate(() => document.documentElement.scrollHeight)
    const width = page.viewportSize()?.width ?? 1440
    await page.screenshot({
      path: join(dir, `${w}-${name}.jpg`),
      type: 'jpeg',
      quality: 80,
      fullPage: true,
      clip: { x: 0, y: 0, width, height: Math.min(height, maxHeight) },
    })
  }
  await openAs(page, 'demo-a', '/')
  const invoiceBig = await idOf(page, 'demo-a', 'invoices', 'INV-A-BIG1')
  const payment0003 = await idOf(page, 'demo-a', 'payments', 'PAY-A-0003')
  const paymentBig = await idOf(page, 'demo-a', 'payments', 'PAY-A-BIG1')
  await expect(page.getByRole('heading', { name: 'Overview' })).toBeVisible()
  await expect(page.getByTestId('freshness').first()).toBeVisible()
  await shot('01-overview')

  await page.goto('/invoices')
  await expect(page.getByRole('table', { name: 'Invoices' })).toBeVisible()
  await shot('02-invoices', w === 'mobile' ? 1700 : 1100)
  await page.goto(`/invoices/${invoiceBig}`)
  await expect(page.getByRole('heading', { name: 'Timeline' })).toBeVisible()
  await expect(page.getByRole('table', { name: 'Invoice timeline' })).toBeVisible()
  await shot('03-invoice-detail')

  await page.goto('/payments')
  await expect(page.getByRole('table', { name: 'Payments' })).toBeVisible()
  await shot('04-payments', w === 'mobile' ? 1700 : 1100)
  await page.goto(`/payments/${payment0003}`)
  await expect(page.getByRole('table', { name: 'Payment timeline' })).toBeVisible()
  await shot('05-payment-detail')

  await page.goto('/exceptions')
  await expect(page.getByRole('table', { name: 'Review queue' })).toBeVisible()
  await page.getByRole('button', { name: 'Show evidence' }).first().click()
  await shot('06-exceptions')

  await page.goto('/ledger')
  await expect(page.getByRole('heading', { name: 'Newest payments' })).toBeVisible()
  await shot('07-ledger-home')
  await page.goto(`/ledger/payments/${paymentBig}`)
  await expect(page.getByRole('table', { name: 'Journals' })).toBeVisible()
  await shot('08-ledger-record')
  await page.getByRole('table', { name: 'Journals' }).getByRole('link').first().click()
  await expect(page.getByRole('heading', { name: 'Lines' })).toBeVisible()
  await shot('09-journal')

  await page.goto('/operations')
  await expect(page.getByTestId('backlog-total')).toBeVisible()
  await shot('10-operations')
})
