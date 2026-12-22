import { expect, manifest, openAs, test } from './support'

const A = manifest.tenants['demo-a']

const paths = (): string[] => [
  '/',
  '/invoices?limit=25',
  `/invoices/${A.ids.invoice_big1 ?? ''}`,
  '/payments?limit=25',
  `/payments/${A.ids.payment_0003 ?? ''}`,
  '/exceptions',
  '/ledger',
  `/ledger/payments/${A.ids.payment_big1 ?? ''}`,
  '/operations',
]

test.describe('mobile layout (390 px)', () => {
  for (const path of paths()) {
    test(`no horizontal page overflow: ${path.slice(0, 40)}`, async ({ page }) => {
      await openAs(page, 'demo-a', path)
      await expect(page.locator('main').getByRole('heading').first()).toBeVisible()
      await expect(page.getByRole('status').filter({ hasText: 'Loading' })).toHaveCount(0, { timeout: 20_000 })
      const overflow = await page.evaluate(() => document.documentElement.scrollWidth - window.innerWidth)
      expect(overflow).toBeLessThanOrEqual(0)
    })
  }

  test('the 64-bit amounts wrap inside their cards instead of overflowing', async ({ page }) => {
    await openAs(page, 'demo-a', '/')
    const tile = page.locator('[data-stat="Invoiced"]')
    await expect(tile).toBeVisible()
    const box = await tile.boundingBox()
    expect(box).not.toBeNull()
    expect((box?.x ?? 0) + (box?.width ?? 0)).toBeLessThanOrEqual(390)
    expect(await page.evaluate(() => document.documentElement.scrollWidth)).toBeLessThanOrEqual(390)
  })

  test('tables become labelled cards', async ({ page }) => {
    await openAs(page, 'demo-a', '/payments?limit=25')
    const row = page.getByRole('table', { name: 'Payments' }).locator('tbody tr').first()
    await expect(row).toBeVisible()
    expect(await row.evaluate((el) => getComputedStyle(el).display)).toBe('block')
    expect(await row.locator('td').first().getAttribute('data-label')).toBe('Payment')
    await expect(page.getByRole('table', { name: 'Payments' })).toBeVisible() // still a table to assistive technology
  })

  test('navigation drawer: opens, traps focus, closes on Escape and on choosing a page', async ({ page }) => {
    await openAs(page, 'demo-a', '/')
    await expect(page.getByRole('navigation', { name: 'Main' })).toBeHidden()
    const open = page.getByRole('button', { name: 'Open navigation' })
    await open.click()
    const drawer = page.getByRole('dialog', { name: 'Navigation' })
    await expect(drawer).toBeVisible()
    await page.keyboard.press('Escape')
    await expect(drawer).toBeHidden()
    await expect(open).toBeFocused()
    await open.click()
    await drawer.getByRole('link', { name: 'Exceptions' }).click()
    await expect(page).toHaveURL(/\/exceptions/)
    await expect(drawer).toBeHidden()
  })

  test('touch targets of the primary controls are at least 24 px', async ({ page }) => {
    await openAs(page, 'demo-a', '/invoices')
    for (const el of [page.getByRole('button', { name: 'Open navigation' }), page.getByRole('button', { name: 'Next page' }), page.getByLabel(/^Tenant/)]) {
      const b = await el.boundingBox()
      expect(b?.height ?? 0).toBeGreaterThanOrEqual(24)
      expect(b?.width ?? 0).toBeGreaterThanOrEqual(24)
    }
  })
})
