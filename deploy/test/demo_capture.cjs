// Screenshots of the operations console and Grafana for the demo (Stage 3E.4). Driven by demo_capture.py, which owns
// the disposable stack; this script only looks at it. Development tool: it uses the Playwright already installed for the
// frontend tests (frontend/node_modules, frontend/.playwright-browsers) and adds no dependency to the product or to the
// portable demo. Loopback targets only.
//
//   node demo_capture.cjs '<json options>'
//   options: { frontend, base, grafana, out, phase, refs }   phase: console | operations | grafana
const { chromium } = require(process.argv[2] ? JSON.parse(process.argv[2]).frontend + '/node_modules/@playwright/test' : '@playwright/test')

const o = JSON.parse(process.argv[2])
for (const u of [o.base, o.grafana].filter(Boolean)) {
  if (!/^http:\/\/127\.0\.0\.1:\d+$/.test(u)) throw new Error('refusing a non-loopback target: ' + u)
}
const SIZES = {
  desktop: { viewport: { width: 1440, height: 900 }, scale: 1 },
  mobile: { viewport: { width: 390, height: 844 }, scale: 2, isMobile: true, hasTouch: true },
}

async function context(browser, size, tenant) {
  const s = SIZES[size]
  const ctx = await browser.newContext({ viewport: s.viewport, deviceScaleFactor: s.scale, isMobile: !!s.isMobile, hasTouch: !!s.hasTouch })
  await ctx.addInitScript((t) => window.localStorage.setItem('ledgerflow.tenant', t), tenant)
  return ctx
}

async function shot(page, file, size, maxHeight) {
  await page.waitForTimeout(500)
  const height = await page.evaluate(() => document.documentElement.scrollHeight)
  const width = SIZES[size].viewport.width
  await page.screenshot({
    path: file, type: 'jpeg', quality: 82, fullPage: true,
    clip: { x: 0, y: 0, width, height: Math.min(height, maxHeight) },
  })
}

async function consolePages(browser, size) {
  const r = o.refs
  const ctx = await context(browser, size, 'demo-a')
  const page = await ctx.newPage()
  const errors = []
  page.on('console', (m) => m.type() === 'error' && errors.push(m.text()))
  page.on('pageerror', (e) => errors.push(e.message))
  const base = `${o.out}/${size}`
  const tall = size === 'mobile' ? 2600 : 1500
  const ready = async (name, role = 'table') => {
    await (role === 'table' ? page.getByRole('table', { name }) : page.getByRole('heading', { name })).first().waitFor()
  }
  await page.goto(o.base + '/')
  await page.getByRole('heading', { name: 'Overview' }).waitFor()
  await page.getByTestId('freshness').first().waitFor()
  await shot(page, `${base}-01-overview-demo-a.jpg`, size, tall)

  await page.goto(`${o.base}/invoices`)
  await ready('Invoices')
  await shot(page, `${base}-02-invoices.jpg`, size, tall)
  await page.goto(`${o.base}/invoices/${r.invoice_id}`)
  await ready('Invoice timeline')
  await shot(page, `${base}-03-invoice-timeline.jpg`, size, tall)

  await page.goto(`${o.base}/payments`)
  await ready('Payments')
  await shot(page, `${base}-04-payments.jpg`, size, tall)
  await page.goto(`${o.base}/payments/${r.early_payment_id}`)
  await ready('Payment timeline')
  await shot(page, `${base}-05-payment-before-invoice-timeline.jpg`, size, tall)

  await page.goto(`${o.base}/exceptions`)
  await ready('Review queue')
  await page.getByRole('button', { name: 'Show evidence' }).first().click()
  await shot(page, `${base}-06-exception-queue.jpg`, size, tall)

  await page.goto(`${o.base}/ledger`)
  await page.getByRole('heading', { name: 'Newest payments' }).waitFor()
  await shot(page, `${base}-07-ledger.jpg`, size, tall)
  await page.goto(`${o.base}/ledger/payments/${r.early_payment_id}`)
  await ready('Journals')
  await page.getByRole('table', { name: 'Journals' }).getByRole('link').first().click()
  await page.getByRole('heading', { name: 'Lines' }).waitFor()
  await shot(page, `${base}-08-journal-explorer.jpg`, size, tall)

  await page.goto(`${o.base}/operations`)
  await page.getByTestId('backlog-total').waitFor()
  await shot(page, `${base}-09-operations.jpg`, size, tall)
  await ctx.close()

  if (size === 'desktop') {
    const ctxB = await context(browser, size, 'demo-b')
    const pb = await ctxB.newPage()
    await pb.goto(o.base + '/')
    await pb.getByRole('heading', { name: 'Overview' }).waitFor()
    await pb.getByTestId('freshness').first().waitFor()
    await shot(pb, `${base}-01-overview-demo-b.jpg`, size, tall)
    await ctxB.close()
  }
  if (errors.length) throw new Error('browser console errors: ' + errors.slice(0, 3).join(' | '))
}

async function operations(browser, size, tag) {
  const ctx = await context(browser, size, o.tenant || 'demo-b')
  const page = await ctx.newPage()
  await page.goto(`${o.base}/operations`)
  await page.getByTestId('backlog-total').waitFor()
  await shot(page, `${o.out}/${size}-operations-${tag}.jpg`, size, size === 'mobile' ? 2600 : 1500)
  await ctx.close()
}

async function grafana(browser, tag, sizes) {
  for (const size of sizes) {
    const ctx = await browser.newContext({ viewport: size === 'mobile' ? { width: 430, height: 1500 } : { width: 1600, height: 1250 }, deviceScaleFactor: size === 'mobile' ? 2 : 1 })
    const p = await ctx.newPage()
    await p.goto(`${o.grafana}/login`)
    await p.fill('input[name="user"]', 'admin')
    await p.fill('input[name="password"]', 'ledgerflow-local-only')
    await p.click('button[type="submit"]')
    await p.waitForTimeout(2500)
    for (const [uid, name] of [['ledgerflow-overview', 'overview'], ['ledgerflow-workers', 'workers'], ['ledgerflow-api', 'api']]) {
      if (size === 'mobile' && name !== 'overview') continue
      await p.goto(`${o.grafana}/d/${uid}?from=now-15m&to=now&kiosk`)
      await p.waitForTimeout(9000)
      await p.screenshot({ path: `${o.out}/${size}-grafana-${name}-${tag}.jpg`, type: 'jpeg', quality: 82 })
    }
    await ctx.close()
  }
}

;(async () => {
  const browser = await chromium.launch()
  try {
    if (o.phase === 'console') {
      await consolePages(browser, 'desktop')
      await consolePages(browser, 'mobile')
    } else if (o.phase === 'operations') {
      await operations(browser, 'desktop', o.tag)
      await operations(browser, 'mobile', o.tag)
    } else if (o.phase === 'grafana') {
      await grafana(browser, o.tag, o.sizes || ['desktop'])
    } else throw new Error('unknown phase ' + o.phase)
  } finally {
    await browser.close()
  }
})().catch((e) => {
  console.error(e)
  process.exit(1)
})
