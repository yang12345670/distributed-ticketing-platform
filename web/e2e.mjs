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
  const available = desktop.getByRole('button', { name: /，可选$/ }).first()
  await available.waitFor()
  const label = (await available.getAttribute('aria-label')).split('，')[0]
  await mobile.goto(url)
  await mobile.getByText('正在排队入场').waitFor()
  await available.click()
  await button(desktop, '确认锁座').click()
  await button(desktop, '取消预订').waitFor()
  await desktop.reload()
  await button(desktop, '取消预订').click()
  await button(desktop, label + '，可选').click()
  await button(desktop, '确认锁座').click()
  await button(desktop, '模拟支付 ¥380').click()
  await desktop.getByText('支付成功').waitFor()
  await desktop.getByRole('article').waitFor()
  assert((await desktop.getByRole('article').innerText()).includes(label))
  const sold = button(mobile, label + '，已售')
  await sold.waitFor()
  assert(await sold.isDisabled())
  assert(await mobile.evaluate(() => document.documentElement.scrollWidth <= innerWidth))
  await desktop.reload()
  await button(desktop, '我的订单').click()
  await desktop.getByText('已取消').waitFor()
  await button(desktop, '查看电子票').click()
  await desktop.getByRole('article').waitFor()
  const next = mobile.getByRole('button', { name: /，可选$/ }).first()
  const nextLabel = await next.getAttribute('aria-label')
  await next.click()
  await button(mobile, '确认锁座').click()
  await button(mobile, '模拟支付 ¥380').waitFor()
  await button(mobile, nextLabel).waitFor({ timeout: 30000 })
  await button(mobile, '我的订单').click()
  await mobile.getByText('已过期').waitFor()
  assert.deepEqual(errors, [])
  console.log('Passed: queue, cancel, resume, pay, ticket, inventory, mobile expiry')
} finally {
  await browser.close()
}
