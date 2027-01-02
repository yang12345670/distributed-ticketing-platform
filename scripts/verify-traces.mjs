// Check an existing local stack with TRACE_SAMPLE_RATIO=1. The reservation
// is cancelled before querying Jaeger, even if an assertion fails.
import assert from 'node:assert/strict'
import { randomBytes } from 'node:crypto'
import { setTimeout as wait } from 'node:timers/promises'

function local(port) {
  const n = Number(port)
  assert.ok(Number.isInteger(n) && n > 0 && n < 65536, 'Invalid local port')
  return 'http://127.0.0.1:' + n
}
const app = local(process.env.APP_PORT || 18080)
const jaeger = local(process.env.JAEGER_PORT || 16686)
const hex = n => randomBytes(n).toString('hex')
const remote = process.env.TRACE_PARENT_TEST === '0' ? null : { trace: hex(16), span: hex(8) }
const key = hex(20)
const traces = []

async function api(route, { token, parent, seatId, orderId } = {}) {
  const [method, path] = route.split(' ')
  const headers = {}
  if (token) headers.Authorization = 'Bearer ' + token
  if (parent) headers.traceparent = '00-' + parent.trace + '-' + parent.span + '-01'
  if (seatId) {
    headers['Content-Type'] = 'application/json'
    headers['Idempotency-Key'] = key
  }
  const endpoint = orderId ? path.replace('{id}', encodeURIComponent(orderId)) : path
  const res = await fetch(app + endpoint, {
    method, headers, redirect: 'error', signal: AbortSignal.timeout(10000),
    body: seatId ? JSON.stringify({ seatId }) : undefined,
  })
  assert.equal(res.status, 200, route + ' returned HTTP ' + res.status)
  const body = await res.json()
  traces.push({ route, parent, id: res.headers.get('X-Trace-ID') })
  return body
}

function traceHeader({ route, parent, id }) {
  assert.ok(/^[a-f0-9]{32}$/.test(id) && id !== '0'.repeat(32),
    route + ' missing X-Trace-ID. Use the tracing overlay with TRACE_SAMPLE_RATIO=1')
  if (parent) assert.ok(parent.trace === id, 'Incoming W3C trace ID changed')
}

async function release(token, seatId, orderId) {
  let lastError
  for (let attempt = 0; attempt < 4; attempt++) {
    try {
      // A lost POST response can still leave a committed reservation.
      if (!orderId) {
        const orders = await api('GET /api/orders', { token })
        orderId = orders.find(o => o.seatId === seatId && o.status === 'held')?.id
      }
      if (orderId) {
        const cancelled = await api('POST /api/orders/{id}/cancel', { token, orderId })
        assert.ok(cancelled.id === orderId && cancelled.status === 'cancelled', 'Hold was not cancelled')
        return
      }
    } catch (err) {
      lastError = err
    }
    await wait(300 * (attempt + 1))
  }
  if (lastError) throw lastError
  if (orderId) throw Error('Could not release the hold. Check the local cluster.')
}

const { token } = await api('POST /api/session')
assert.ok(typeof token === 'string' && token.length > 64, 'Session missing')
traceHeader(traces[0])
const { seats } = await api('GET /api/event')
const seatId = seats.find(s => s.status === 'available')?.id
assert.ok(seatId, 'No available seat on this deployment')
const queue = await api('GET /api/queue', { token, parent: remote })
assert.ok(queue.admitted, 'Use a quiet local stack with an open admission slot')
let held
try {
  held = await api('POST /api/orders', { token, seatId })
  assert.ok(held.id && held.seatId === seatId && held.status === 'held', 'Invalid reservation')
  traceHeader(traces.at(-1))
} finally {
  await release(token, seatId, held?.id)
}
const history = await api('GET /api/orders', { token })
assert.ok(history.length === 1 && history[0].id === held.id && history[0].status === 'cancelled',
  'Expected exactly one cancelled order')
const inventory = await api('GET /api/event')
assert.ok(inventory.seats.some(s => s.id === seatId && s.status === 'available'), 'Seat is still occupied')
for (const request of traces) traceHeader(request)
assert.equal(new Set(traces.map(r => r.id)).size, traces.length, 'Expected separate HTTP traces')

// Check complete decoded Jaeger responses, including resource labels,
// process metadata, attributes and logs. Never print the raw trace payload.
const privateValues = [token, ...token.split('.'), held.id, key]
function checkTrace(trace, { route, id, parent }) {
  const spans = trace.spans.filter(s => s.traceID === id &&
    trace.processes[s.processID]?.serviceName === 'soundstage' &&
    !s.tags?.some(t => (t.key === 'error' && String(t.value) === 'true') ||
      (t.key === 'otel.status_code' && t.value === 'ERROR')))
  const children = (name, parentID) => spans.filter(s => s.operationName === name &&
    s.references?.some(ref => ref.refType === 'CHILD_OF' && ref.traceID === id && ref.spanID === parentID))
  const root = parent ? children(route, parent.span)[0] : spans.find(s => s.operationName === route &&
    !s.references?.some(ref => ref.refType === 'CHILD_OF'))
  if (!root) return
  const verified = [root]
  if (route === 'GET /api/queue' || route === 'POST /api/orders') {
    const operation = route === 'GET /api/queue' ? 'redis.queue' : 'redis.admission'
    const redis = children(operation, root.spanID)[0]
    if (!redis) return
    verified.push(redis)
  }
  if (route === 'POST /api/orders' || route === 'POST /api/orders/{id}/cancel') {
    const operation = route === 'POST /api/orders' ? 'booking.reserve' : 'booking.cancelled'
    const booking = children(operation, root.spanID)[0]
    if (!booking) return
    // There can be more than one producer on redelivery. The projection
    // must point to the matching producer, not merely share its trace ID.
    const producer = children('kafka.publish', booking.spanID)
      .find(s => children('kafka.project', s.spanID).length)
    if (!producer) return
    verified.push(booking, producer, children('kafka.project', producer.spanID)[0])
  }
  assert.equal(new Set(verified.map(s => s.spanID)).size, verified.length, 'Repeated span ID')
  return verified.map(s => s.operationName)
}

async function verify(request) {
  const deadline = performance.now() + 60000
  while (performance.now() < deadline) {
    const response = await fetch(jaeger + '/api/traces/' + request.id, {
      redirect: 'error', signal: AbortSignal.timeout(5000),
    })
    if (response.status === 404) {
      await response.body?.cancel()
    } else {
      assert.equal(response.status, 200, 'Jaeger returned HTTP ' + response.status)
      const payload = await response.json()
      const decoded = JSON.stringify(payload)
      assert.ok(!privateValues.some(value => decoded.includes(value)), 'Private value in Jaeger response')
      const trace = payload.data?.find(t => t.traceID === request.id)
      const operations = trace && checkTrace(trace, request)
      if (operations) return operations
    }
    await wait(500)
  }
  throw Error('Missing sampled spans or parent references for ' + request.route)
}

const operations = await Promise.all(traces.map(verify))
console.log(JSON.stringify({
  service: 'soundstage', httpTraces: operations.length, operations,
  incomingParentChecked: Boolean(remote), privateValuesFound: false, seatReleased: true,
}, null, 2))
