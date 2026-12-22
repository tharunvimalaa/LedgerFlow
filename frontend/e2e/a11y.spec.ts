import AxeBuilder from '@axe-core/playwright'
import { expect, manifest, openAs, test } from './support'

const A = manifest.tenants['demo-a']

const screens = (): [string, string][] => [
  ['overview', '/'],
  ['invoices', '/invoices?limit=25'],
  ['invoice detail', `/invoices/${A.ids.invoice_big1 ?? ''}`],
  ['payments', '/payments?limit=25'],
  ['payment detail', `/payments/${A.ids.payment_0003 ?? ''}`],
  ['exceptions', '/exceptions'],
  ['ledger explorer', '/ledger'],
  ['journals of a payment', `/ledger/payments/${A.ids.payment_big1 ?? ''}`],
  ['operations', '/operations'],
]

test.describe('accessibility (axe, WCAG 2.1 A and AA)', () => {
  for (const [name, path] of screens()) {
    test(`no violations: ${name}`, async ({ page }) => {
      await openAs(page, 'demo-a', path)
      await expect(page.locator('main').getByRole('heading').first()).toBeVisible()
      await expect(page.getByRole('status').filter({ hasText: 'Loading' })).toHaveCount(0, { timeout: 20_000 })
      const result = await new AxeBuilder({ page }).withTags(['wcag2a', 'wcag2aa', 'wcag21a', 'wcag21aa']).analyze()
      expect(result.violations.map((v) => `${v.id}: ${v.help} (${v.nodes.length}) ${v.nodes[0]?.html.slice(0, 120) ?? ''}`)).toEqual([])
    })
  }

  test('no violations: delivery dialog and expanded evidence', async ({ page }) => {
    await openAs(page, 'demo-a', `/payments/${A.ids.payment_0003 ?? ''}`)
    await page.getByRole('button', { name: /Delivery details for event/ }).first().click()
    await expect(page.getByRole('dialog')).toContainText('Receipt journal')
    const dialog = await new AxeBuilder({ page }).withTags(['wcag2a', 'wcag2aa', 'wcag21aa']).analyze()
    expect(dialog.violations.map((v) => v.id)).toEqual([])
    await page.keyboard.press('Escape')
    await page.goto('/exceptions')
    await page.getByRole('button', { name: 'Show evidence' }).first().click()
    const ev = await new AxeBuilder({ page }).withTags(['wcag2a', 'wcag2aa', 'wcag21aa']).analyze()
    expect(ev.violations.map((v) => v.id)).toEqual([])
  })
})

test.describe('keyboard', () => {
  test('skip link, tenant selector and tables work from the keyboard', async ({ page, isMobile }) => {
    test.skip(isMobile, 'keyboard flow is checked at desktop width')
    await openAs(page, 'demo-a', '/invoices?limit=25')
    await page.keyboard.press('Tab')
    await expect(page.getByRole('link', { name: 'Skip to content' })).toBeFocused()
    await page.keyboard.press('Enter')
    await expect(page.locator('main')).toBeFocused()
    // reach the first invoice link by keyboard alone and open it
    await page.getByRole('link', { name: 'Invoices', exact: true }).focus()
    for (let i = 0; i < 40; i++) {
      await page.keyboard.press('Tab')
      const onLink = await page.evaluate(() => document.activeElement?.tagName === 'A' && document.activeElement.textContent.includes('INV-A-0001'))
      if (onLink) break
    }
    await expect(page.locator(':focus')).toContainText('INV-A-0001')
    await page.keyboard.press('Enter')
    await expect(page).toHaveURL(/\/invoices\/[0-9a-f-]{36}/)
  })

  test('the delivery dialog traps focus and returns it on close', async ({ page, isMobile }) => {
    test.skip(isMobile, 'desktop')
    await openAs(page, 'demo-a', `/payments/${A.ids.payment_0003 ?? ''}`)
    const trigger = page.getByRole('button', { name: /Delivery details for event/ }).first()
    await trigger.focus()
    await page.keyboard.press('Enter')
    const dialog = page.getByRole('dialog')
    await expect(dialog).toBeVisible()
    for (let i = 0; i < 6; i++) {
      await page.keyboard.press('Tab')
      expect(await page.evaluate(() => document.activeElement?.closest('[role="dialog"]') !== null)).toBe(true)
    }
    await page.keyboard.press('Escape')
    await expect(dialog).toBeHidden()
    await expect(trigger).toBeFocused()
  })
})
