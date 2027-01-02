// Read-only checks for the provisioned Grafana dashboard and all its PromQL queries.
import assert from 'node:assert/strict'
import { readFile } from 'node:fs/promises'
import { setTimeout as sleep } from 'node:timers/promises'

const dashboard = JSON.parse(await readFile(new URL('grafana/soundstage.json', import.meta.url)))
const expressions = d => d.panels.flatMap(p => p.targets.map(t => t.expr)).sort()
const queries = expressions(dashboard)
const source = 'soundstage-prometheus'
const grid = new Set()
assert.equal(dashboard.uid, 'soundstage')
assert.ok(queries.length > 0)
assert.equal(new Set(dashboard.panels.map(p => p.id)).size, dashboard.panels.length)
for (const panel of dashboard.panels) {
  assert.equal(panel.datasource.uid, source)
  assert.ok(panel.targets.length && panel.targets.every(t => t.expr && t.refId), panel.title)
  const { x, y, w, h } = panel.gridPos
  assert.ok(x >= 0 && y >= 0 && w > 0 && h > 0 && x + w <= 24, panel.title)
  for (let row = y; row < y + h; row++) {
    for (let col = x; col < x + w; col++) {
      const cell = row + ',' + col
      assert.ok(!grid.has(cell), 'Panel overlap at ' + panel.title)
      grid.add(cell)
    }
  }
}
console.log('Validated', dashboard.panels.length, 'panels and', queries.length, 'query definitions')
if (process.argv.includes('--offline')) process.exit(0)

const prom = 'http://127.0.0.1:' + (process.env.PROMETHEUS_PORT || 9090)
const grafana = 'http://127.0.0.1:' + (process.env.GRAFANA_PORT || 3000)
const expected = Number(process.env.EXPECTED_REPLICAS || 3)
assert.ok(Number.isInteger(expected) && expected > 0)

async function get(url) {
  const res = await fetch(url, { signal: AbortSignal.timeout(5000) })
  if (!res.ok) throw Error(url + ' returned ' + res.status + ' ' + (await res.text()).slice(0, 180))
  return res.json()
}

async function query(expr, url = prom) {
  const result = await get(url + '/api/v1/query?query=' + encodeURIComponent(expr))
  assert.equal(result.status, 'success', expr)
  return result.data.result
}

const api = await get(grafana + '/api/dashboards/uid/' + dashboard.uid)
assert.deepEqual(expressions(api.dashboard), queries, 'Rebuild Grafana after changing the dashboard')
const up = 'up{job="ticketing"}'
const deadline = Date.now() + 60000
let healthy
do {
  healthy = (await query(up + ' == 1')).map(r => r.metric.instance)
  if (new Set(healthy).size === expected) break
  await sleep(1000)
} while (Date.now() < deadline)
assert.equal(new Set(healthy).size, expected, 'Healthy Prometheus targets')
const proxy = grafana + '/api/datasources/proxy/uid/' + source
healthy.sort()
const viaGrafana = await query(up + ' == 1', proxy)
assert.deepEqual(viaGrafana.map(r => r.metric.instance).sort(), healthy)
for (const name of ['queue_waiting', 'queue_active', 'holds_overdue', 'holds_oldest_overdue_seconds',
  'outbox_pending', 'outbox_oldest_pending_seconds', 'db_connections', 'db_wait_total',
  'db_wait_seconds_total', 'reservation_duration_seconds_bucket']) {
  const instances = await query('count by (instance) (ticketing_' + name + '{job="ticketing"})')
  assert.deepEqual(instances.map(r => r.metric.instance).sort(), healthy, 'Missing metric ticketing_' + name)
}
for (const selector of [
  'ticketing_http_requests_total{job="ticketing",route="/api/orders",method="POST",code="200"}',
  'ticketing_db_connections{job="ticketing",state="in_use"}',
  'ticketing_db_connections{job="ticketing",state="max"}',
  'ticketing_collector_success{job="ticketing"} == 1',
]) {
  const samples = await query('count by (instance) (' + selector + ')')
  assert.deepEqual(samples.map(r => r.metric.instance).sort(), healthy, selector)
  if (selector.startsWith('ticketing_collector_success')) {
    assert.ok(samples.every(r => Number(r.value[1]) === 3), 'Expected Redis, hold and outbox metrics')
  }
}
for (const expr of new Set(queries)) await query(expr)
console.log('Grafana and Prometheus agree on', expected, 'healthy replicas. All dashboard queries executed successfully.')
