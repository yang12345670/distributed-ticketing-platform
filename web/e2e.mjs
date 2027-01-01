// Run against a disposable single-slot room. One ticket is sold on each run.
import assert from 'node:assert/strict'
import { chromium } from 'playwright'

const url = process.env.E2E_URL
assert(url, 'Set E2E_URL to the isolated test app (QUEUE_MAX_ACTIVE=1, HOLD_SECONDS=12)')
const browser = await chromium.launch({ channel: process.env.CHROME_CHANNEL || undefined })
const button = (page, name) => page.getByRole('button', { name, exact: true })
const errors = []
try {
  const desktop = await browser.newPage({ viewport: { width: 1440, height: 920 } })
  const mobile = await browser.newPage({ viewport: { width: 390, height: 844 }, isMobile: true })
  for (const page of [desktop, mobile]) {
    page.on('pageerror', e => errors.push(String(e)))
    page.setDefaultTimeout(20000)
  }
  await desktop.goto(url)
  assert.equal(await desktop.locator('html').getAttribute('lang'), 'en-US')
  const available = desktop.getByRole('button', { name: /, Available$/ }).first()
  await available.waitFor()
  const label = (await available.getAttribute('aria-label')).replace(/, Available$/, '')
  await mobile.goto(url)
  await mobile.getByText('Waiting room').waitFor()
  await available.click()
  await button(desktop, 'Hold seat').click()
  await button(desktop, 'Cancel reservation').waitFor()
  await desktop.reload()
  await button(desktop, 'Cancel reservation').click()
  await button(desktop, label + ', Available').click()
  await button(desktop, 'Hold seat').click()
  await button(desktop, 'Simulate payment').click()
  await desktop.getByText('Payment successful').waitFor()
  await desktop.getByRole('article').waitFor()
  assert((await desktop.getByRole('article').innerText()).includes(label))
  const sold = button(mobile, label + ', Sold')
  await sold.waitFor()
  assert(await sold.isDisabled())
  assert(await mobile.evaluate(() => document.documentElement.scrollWidth <= innerWidth))
  await desktop.reload()
  await button(desktop, 'My orders').click()
  await desktop.getByRole('dialog').getByText('Cancelled', { exact: true }).waitFor()
  await button(desktop, 'View ticket').click()
  await desktop.getByRole('article').waitFor()
  const next = mobile.getByRole('button', { name: /, Available$/ }).first()
  const nextLabel = await next.getAttribute('aria-label')
  await next.click()
  await button(mobile, 'Hold seat').click()
  await button(mobile, 'Simulate payment').waitFor()
  await button(mobile, nextLabel).waitFor({ timeout: 30000 })
  await button(mobile, 'My orders').click()
  await mobile.getByRole('dialog').getByText('Expired', { exact: true }).waitFor()
  assert.deepEqual(errors, [])
  console.log('Passed: queue, cancel, resume, pay, ticket, inventory, mobile expiry')
} finally {
  await browser.close()
}
