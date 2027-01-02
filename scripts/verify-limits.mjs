// Exercise the standard limits on an existing local gateway. Invalid seat
// payloads stop at validation, and the new buyers never enter the queue.
import assert from 'node:assert/strict'
import { execFileSync } from 'node:child_process'
import { setTimeout as wait } from 'node:timers/promises'

const port = Number(process.env.APP_PORT || 18080)
assert.ok(Number.isInteger(port) && port > 0 && port < 65536)
const origin = 'http://127.0.0.1:' + port + '/api/'
const gateway = process.env.GATEWAY_CONTAINER
if (gateway) assert.match(gateway, /^[a-zA-Z0-9][a-zA-Z0-9_.-]+$/)
let calls = 0

async function request(method, path, token) {
  // Nginx should replace this untrusted value on every request. The IP
  // budget below must still be shared when the supplied address changes.
  const headers = { 'X-Forwarded-For': '203.0.113.' + (++calls % 250 + 1) }
  if (gateway) headers['X-Request-ID'] = 'verify'
  if (token) headers.Authorization = 'Bearer ' + token
  const malformed = method === 'POST' && path === 'orders'
  if (malformed) {
    headers['Content-Type'] = 'application/json'
    headers['Idempotency-Key'] = 'verify-' + calls
  }
  const res = await fetch(origin + path, {
    method, headers, redirect: 'error', signal: AbortSignal.timeout(4000),
    body: malformed ? '{}' : undefined,
  })
  const trace = res.headers.get('X-Request-ID')
  if (gateway) assert.match(trace, /^[0-9a-f]{32}$/)
  const retry = Number(res.headers.get('Retry-After'))
  if (res.status === 429) assert.ok(Number.isInteger(retry) && retry > 0 && retry <= 15)
  return { status: res.status, retry, trace, data: await res.json() }
}

async function session() {
  const { status, data } = await request('POST', 'session')
  assert.equal(status, 200)
  assert.ok(typeof data.token === 'string' && data.token.length > 64)
  return data.token
}

async function trigger(send, ordinary, burst, interval) {
  const traces = []
  let admitted = 0, rejected = 0
  const start = performance.now()
  for (let i = 0; i < burst + 10; i++) {
    const response = await send()
    traces.push(response.trace)
    if (response.status === ordinary) {
      admitted++
      assert.ok(admitted <= burst + Math.floor((performance.now() - start) / interval))
    } else {
      assert.equal(response.status, 429)
      assert.ok(admitted >= burst, 'Use an idle local gateway for the check')
      rejected++
      if (rejected === 3) {
        assert.equal(response.retry, 15)
        return { admitted, rejected, traces }
      }
      assert.equal(response.retry, 1)
    }
  }
  throw Error('No cooldown after the expected request burst')
}

const first = await session()
const other = await session()
assert.ok(first !== other)
const hold = () => request('POST', 'orders', first)
const missing = () => request('GET', 'orders')
const [buyer, address] = await Promise.all([
  trigger(hold, 400, 4, 1000),
  trigger(missing, 401, 24, 500),
])
// A reservation cooldown must leave other buyers and order history usable.
assert.equal((await request('POST', 'orders', other)).status, 400)
const history = await request('GET', 'orders', first)
assert.equal(history.status, 200)
assert.deepEqual(history.data, [])

await wait(1100)
const remaining = await Promise.all([hold(), missing()])
for (const r of remaining) {
  assert.equal(r.status, 429)
  assert.ok(r.retry < 15, 'The cooldown was extended')
}
await wait(Math.max(...remaining.map(r => r.retry)) * 1000 + 100)
assert.equal((await hold()).status, 400)
assert.equal((await missing()).status, 401)
assert.deepEqual((await request('GET', 'orders', first)).data, [])

// Optionally prove routing across replicas from private gateway logs.
// No identities, addresses or request IDs appear in the report.
function replicas(traces) {
  if (!gateway) return undefined
  const logs = execFileSync('docker', ['logs', '--since', '60s', gateway], {
    stdio: ['ignore', 'pipe', 'ignore'], encoding: 'utf8',
  })
  const upstream = new Map()
  for (const [, id, peers] of logs.matchAll(/^route ([a-f0-9]{32}) (.+) \d{3}$/gm)) {
    upstream.set(id, peers.split(', ').at(-1))
  }
  const targets = new Set(traces.map(id => upstream.get(id)))
  assert.ok(!targets.has(undefined) && targets.size >= 2, 'Expected multiple traced upstreams')
  return targets.size
}

const summary = ({ admitted, rejected, traces }) => ({
  admittedToValidation: admitted, rejectionsToTriggerCooldown: rejected,
  replicasObserved: replicas(traces),
})
console.log(JSON.stringify({
  session: summary(buyer), ip: summary(address), cooldownSeconds: 15,
  otherSessionAllowed: true, historyAvailable: true, cooldownExpired: true,
}, null, 2))
