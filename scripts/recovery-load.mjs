// Run from the repository root. Only the new, isolated project is disrupted.
// Redirect stdout to capture one JSON record. Compose logs go to stderr.
import assert from 'node:assert/strict'
import { execFileSync } from 'node:child_process'
import { randomBytes } from 'node:crypto'
import { setTimeout as sleep } from 'node:timers/promises'

const project = 'ticket-recovery-' + randomBytes(8).toString('hex')
const env = { ...process.env, APP_PORT: '0', HOLD_SECONDS: '300', QUEUE_MAX_ACTIVE: '500', QUEUE_RATE: '500' }
const compose = env.COMPOSE_BIN ? [env.COMPOSE_BIN] : ['docker', 'compose']
function run(...args) {
  const capture = ['port', 'ps', 'exec'].includes(args[0])
  return execFileSync(compose[0], [...compose.slice(1), '-f', 'compose.yaml', '-p', project, ...args],
    { env, encoding: 'utf8', stdio: ['ignore', capture ? 'pipe' : 2, 2] })?.trim()
}
const sql = query => run('exec', '-T', 'mysql', 'sh', '-c',
  'MYSQL_PWD="$MYSQL_PASSWORD" mysql -u"$MYSQL_USER" -NBr "$MYSQL_DATABASE" -e "$1"', 'sh', query)

let base
async function api(path, token, method = 'GET', data, key) {
  const headers = { 'Content-Type': 'application/json' }
  if (token) headers.Authorization = 'Bearer ' + token
  if (key) headers['Idempotency-Key'] = key
  const response = await fetch(base + '/api/' + path, {
    method, headers, body: JSON.stringify(data), signal: AbortSignal.timeout(8000),
  })
  const value = await response.json()
  assert.equal(response.status, 200, path + ' returned ' + JSON.stringify(value))
  return value
}

async function until(check, description) {
  const deadline = performance.now() + 90000
  while (performance.now() < deadline) {
    if (await check()) return
    await sleep(200)
  }
  throw Error('Timed out waiting for ' + description)
}

async function connect() {
  // Restarting a container can reassign its ephemeral host port.
  base = 'http://' + run('port', 'app', '8080')
  await until(() => api('health').then(r => r.ok).catch(() => false), 'API')
}

async function reserve(user, action) {
  const { token, seatId, orders } = user
  assert((await api('queue', token)).admitted)
  const held = await api('orders', token, 'POST', {seatId}, 'hold-' + orders.length)
  assert.equal(held.status, 'held')
  assert.equal(held.seatId, seatId)
  const terminal = await api('orders/' + held.id + '/' + action, token, 'POST')
  assert.deepEqual(terminal, { ...held, status: action === 'pay' ? 'paid' : 'cancelled', ticketReady: false })
  orders.push(terminal)
}

// Check every order in every session, including IDs, seat ownership, prices,
// timestamps, status and ticket readiness. Never infer success from row counts.
let nextHistory = 0
async function history(users, issued) {
  // Keep each 96-client sweep within the shared IP history budget.
  const delay = nextHistory - performance.now()
  if (delay > 0) await sleep(delay)
  nextHistory = performance.now() + 550
  const counts = await Promise.all(users.map(async ({token, orders}) => {
    const all = await api('orders', token)
    const expected = new Map(orders.map(o => [o.id, o]))
    let ready = 0
    for (const order of all) {
      const previous = expected.get(order.id)
      assert(previous, 'Missing, duplicate or foreign order ' + order.id)
      expected.delete(order.id)
      if (issued && order.status === 'paid' && order.ticketReady) ready++
      assert.deepEqual(order, { ...previous, ticketReady: issued && order.status === 'paid' && order.ticketReady })
    }
    assert.equal(expected.size, 0)
    return ready
  }))
  return counts.reduce((a, b) => a + b, 0)
}

// One consistent SQL statement covers both sides of each relation.
// The healthy warm-up order accounts for two messages before injection.
function audit(recovered) {
  const result = JSON.parse(sql(`SELECT JSON_OBJECT(
    'seats', (SELECT COUNT(*) FROM seats),
    'orders', (SELECT COUNT(*) FROM orders),
    'paid', (SELECT COUNT(*) FROM orders WHERE status='paid'),
    'cancelled', (SELECT COUNT(*) FROM orders WHERE status='cancelled'),
    'oversold', (SELECT COUNT(*) FROM
      (SELECT seat_id FROM orders WHERE status IN ('held','paid') GROUP BY seat_id HAVING COUNT(*)>1) x),
    'wrongSeats', (SELECT COUNT(*) FROM seats s LEFT JOIN orders o ON o.id=s.order_id
      WHERE o.id IS NULL OR o.seat_id<>s.id OR o.status<>'paid'),
    'wrongOrders', (SELECT COUNT(*) FROM orders o LEFT JOIN seats s ON o.seat_id=s.id
      WHERE o.version<>2 OR s.id IS NULL OR (o.status='paid')<>(s.order_id<=>o.id)),
    'outbox', (SELECT COUNT(*) FROM outbox),
    'missingEvents', (SELECT COUNT(*) FROM orders o LEFT JOIN outbox a ON a.order_id=o.id AND a.version=1
      LEFT JOIN outbox b ON b.order_id=o.id AND b.version=2 WHERE a.id IS NULL OR b.id IS NULL),
    'pending', (SELECT COUNT(*) FROM outbox WHERE next_attempt IS NOT NULL),
    'published', (SELECT COUNT(*) FROM outbox WHERE published_at IS NOT NULL),
    'inbox', (SELECT COUNT(*) FROM inbox),
    'wrongReceipts', (SELECT COUNT(*) FROM outbox b LEFT JOIN inbox i USING(order_id,version)
      WHERE (i.order_id IS NULL)<>(b.next_attempt IS NOT NULL)),
    'projections', (SELECT COUNT(*) FROM order_projection),
    'wrongProjections', (SELECT COUNT(*) FROM order_projection p LEFT JOIN orders o ON p.order_id=o.id
      WHERE o.id IS NULL OR p.owner<>o.owner OR p.seat_id<>o.seat_id OR p.price<>o.price
      OR p.version<>o.version OR p.status<>o.status OR p.created_at<>o.created_at OR p.expires_at<>o.expires_at)
    )`))
  const applied = recovered ? 2000 : 2
  assert.deepEqual(result, {
    seats: 96, orders: 1000, paid: 96, cancelled: 904, oversold: 0, wrongSeats: 0,
    wrongOrders: 0, outbox: 2000, missingEvents: 0, pending: 2000 - applied,
    published: applied, inbox: applied, wrongReceipts: 0, projections: applied / 2, wrongProjections: 0,
  })
  return result
}

const elapsed = start => Math.round(performance.now() - start)
try {
  run('up', '-d', '--build', '--wait', 'app')
  await connect()
  const event = await api('event')
  assert.equal(event.seats.length, 96)
  assert(event.seats.every(s => s.status === 'available'))
  const users = await Promise.all(event.seats.map(async ({id}) => ({
    token: (await api('session', undefined, 'POST')).token, seatId: id, orders: [],
  })))
  await reserve(users[0], 'cancel')
  await until(() => sql('SELECT COUNT(*) FROM inbox') === '2', 'warm-up delivery')

  run('stop', 'kafka')
  const outage = performance.now()
  // 903 cancellations recycle the same inventory, then all 96 seats sell.
  for (let n = 903; n > 0; n -= 96) {
    await Promise.all(users.slice(0, n).map(user => reserve(user, 'cancel')))
    // Each buyer may start one new reservation per second. Exercise the
    // standard anti-bot policy even when Kafka is unavailable.
    await sleep(1000)
  }
  await Promise.all(users.map(user => reserve(user, 'pay')))
  const workloadMs = elapsed(outage)
  const sold = await api('event')
  assert.deepEqual(sold.seats, event.seats.map(({id}) => ({id, status: 'sold'})))
  await history(users, false)
  const offline = audit(false)

  // Start only the killed app container. Compose might also start its broker dependency.
  const appID = run('ps', '-q', 'app')
  assert.match(appID, /^[a-f0-9]{12,64}$/)
  const crash = performance.now()
  run('kill', '-s', 'SIGKILL', 'app')
  execFileSync('docker', ['start', appID], {env})
  await connect()
  assert.equal(run('ps', '--status', 'running', '-q', 'kafka'), '')
  await history(users, false)
  assert.deepEqual(await api('event'), sold)
  audit(false)

  const restart = performance.now()
  run('start', 'kafka')
  await until(async () => (await history(users, true)) === users.length, 'all paid tickets')
  const ticketsMs = elapsed(restart)
  await until(() => sql('SELECT COUNT(*) FROM outbox WHERE next_attempt IS NOT NULL') === '0', 'all receipts')
  const online = audit(true)
  assert.deepEqual(await api('event'), sold)
  const verifiedMs = elapsed(restart)
  const report = {
    startedAt: new Date(performance.timeOrigin).toISOString(), sessions: users.length,
    outageOrders: 999, workloadMs, brokerStartToAllTicketsMs: ticketsMs,
    brokerStartToVerifiedMs: verifiedMs, apiKillToVerifiedMs: elapsed(crash),
    brokerStoppedToVerifiedMs: elapsed(outage), offline, online,
  }
  console.log(JSON.stringify(report, null, 2))
  assert(verifiedMs <= 30000, 'Recovery exceeded 30 seconds after broker restart')
} catch (error) {
  run('logs', '--tail', '40', 'app')
  throw error
} finally {
  run('down', '-v', '--remove-orphans', '--rmi', 'local')
}
