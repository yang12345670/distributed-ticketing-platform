// Exercise three replicas through Nginx. All container operations use the
// disposable Compose project created here. Redirect stdout for a JSON report.
import assert from 'node:assert/strict'
import { execFileSync } from 'node:child_process'
import { randomBytes } from 'node:crypto'
import { setTimeout as wait } from 'node:timers/promises'

const project = 'ticket-cluster-' + randomBytes(8).toString('hex')
const env = { ...process.env, APP_PORT: '0', HOLD_SECONDS: '300', QUEUE_MAX_ACTIVE: '100', QUEUE_RATE: '200' }
const compose = env.COMPOSE_BIN ? [env.COMPOSE_BIN] : ['docker', 'compose']
function run(...args) {
  const capture = ['port', 'ps', 'exec'].includes(args[0])
  return execFileSync(compose[0], [...compose.slice(1), '-f', 'compose.yaml',
    '-f', 'compose.cluster.yaml', '-p', project, ...args],
    { env, encoding: 'utf8', stdio: ['ignore', capture ? 'pipe' : 2, 2] })?.trim()
}
const docker = (...args) => execFileSync('docker', args, {
  env, encoding: 'utf8', stdio: ['ignore', 'pipe', args[0] === 'logs' ? 'ignore' : 2],
}).trim()

function replicas() {
  const ids = run('ps', '--status', 'running', '-q', 'app').split('\n')
  const containers = JSON.parse(docker('inspect', ...ids))
  return new Map(containers.map(c => {
    assert.equal(c.Config.Labels['com.docker.compose.project'], project)
    assert.equal(c.Config.Labels['com.docker.compose.service'], 'app')
    assert(!c.NetworkSettings.Ports?.['8080/tcp'], 'An app port is public')
    const ip = c.NetworkSettings.Networks[project + '_default'].IPAddress
    assert(ip)
    return [ip + ':8080', { id: c.Id, index: Number(c.Config.Labels['com.docker.compose.container-number']) }]
  }))
}

let base, gateway, packagedImage
async function api(path, { token, method = 'GET', data, key, expected = [200] } = {}) {
  const headers = { 'X-Request-ID': 'trace', 'Content-Type': 'application/json' }
  if (token) headers.Authorization = 'Bearer ' + token
  if (key) headers['Idempotency-Key'] = key
  const res = await fetch(base + '/api/' + path, {
    method, headers, body: JSON.stringify(data), signal: AbortSignal.timeout(8000),
  })
  const routeID = res.headers.get('X-Request-ID')
  assert.match(routeID, /^[0-9a-f]{32}$/)
  assert(expected.includes(res.status), `${method} ${path} returned ${res.status}`)
  return { routeID, status: res.status, value: await res.json() }
}

async function until(test, name, timeout = 90000) {
  const deadline = performance.now() + timeout
  do {
    if (await test()) return
    await wait(250)
  } while (performance.now() < deadline)
  throw Error('Timed out waiting for ' + name)
}

// Match the generated request IDs to the final upstream in private Nginx
// logs. Never infer routing from request order or publish replica addresses.
async function routes(responses) {
  const seen = new Map()
  await until(() => {
    for (const [, id, peers] of docker('logs', gateway).matchAll(/^route ([a-f0-9]{32}) (.+) \d{3}$/gm)) {
      seen.set(id, peers.split(', ').at(-1))
    }
    return responses.every(r => seen.has(r.routeID))
  }, 'gateway traces', 5000)
  return responses.map(r => seen.get(r.routeID))
}

async function cover(nodes, check, concurrency = 9) {
  const seen = new Set()
  await until(async () => {
    const responses = await Promise.all(Array.from({ length: concurrency }, check))
    for (const addr of await routes(responses)) {
      assert(nodes.has(addr), 'Unexpected upstream')
      seen.add(addr)
    }
    return seen.size === nodes.size
  }, 'traffic across every live replica')
}

const health = async () => {
  const response = await api('health')
  assert.equal(response.value.ok, true)
  return response
}
const reserve = token => api('orders', {
  token, method: 'POST', data: { seatId: 'A1' }, key: 'first-hold', expected: [200, 409],
})
const sql = query => run('exec', '-T', 'mysql', 'sh', '-c',
  'MYSQL_PWD="$MYSQL_PASSWORD" mysql -u"$MYSQL_USER" -NBr "$MYSQL_DATABASE" -e "$1"', 'sh', query)

try {
  run('up', '-d', '--build', '--wait', 'gateway')
  base = 'http://' + run('port', 'gateway', '8080')
  gateway = run('ps', '-q', 'gateway')
  const nodes = replicas()
  assert.equal(nodes.size, 3)
  await cover(nodes, health)
  const metrics = await fetch(base + '/metrics', { signal: AbortSignal.timeout(5000) })
  assert.equal(metrics.status, 404)
  await metrics.body.cancel()
  for (const addr of nodes.keys()) {
    const scrape = run('exec', '-T', 'gateway', 'wget', '-q', '-T', '4', '-O', '-', 'http://' + addr + '/metrics')
    assert.match(scrape, /^ticketing_http_requests_total\{/m)
  }

  const tokens = await Promise.all(Array.from({ length: 64 }, async () => {
    const { token } = (await api('session', { method: 'POST' })).value
    assert((await api('queue', { token })).value.admitted)
    return token
  }))
  assert.equal(new Set(tokens).size, tokens.length)
  const attempts = await Promise.all(tokens.map(reserve))
  const upstreams = await routes(attempts)
  assert.deepEqual(new Set(upstreams), new Set(nodes.keys()))
  assert.equal(attempts.filter(r => r.status === 200).length, 1)
  const winner = attempts.findIndex(r => r.status === 200)
  const held = attempts[winner].value
  const token = tokens[winner]
  assert.equal(held.status, 'held')
  assert.equal(held.seatId, 'A1')

  // Kill precisely the process that created the winning reservation.
  const victim = nodes.get(upstreams[winner])
  const start = performance.now()
  docker('kill', '--signal=KILL', victim.id)
  const survivors = replicas()
  assert.equal(survivors.size, 2)
  await cover(survivors, health)
  const replay = await reserve(token)
  assert.deepEqual(replay.value, held)
  const paid = await api('orders/' + held.id + '/pay', { token, method: 'POST' })
  assert.equal(paid.value.id, held.id)
  assert.equal(paid.value.status, 'paid')
  const paymentMs = Math.round(performance.now() - start)
  const [retriedBy, paidBy] = await routes([replay, paid])
  assert(survivors.has(retriedBy) && survivors.has(paidBy))

  const history = async () => {
    const result = await api('orders', { token })
    assert.equal(result.value.length, 1)
    assert.equal(result.value[0].id, held.id)
    assert.equal(result.value[0].status, 'paid')
    return result
  }
  await until(async () => (await history()).value[0].ticketReady, 'ticket on surviving replicas')
  const ticketMs = Math.round(performance.now() - start)
  docker('start', victim.id)
  const restored = replicas()
  assert.equal(restored.size, 3)
  // Check one authenticated read per polling interval after the restart.
  // The history quota is shared by all replicas (four reads per second).
  await wait(250)
  await cover(restored, async () => {
    const result = await history()
    assert(result.value[0].ticketReady)
    return result
  }, 1)
  const seats = (await api('event')).value.seats
  assert.equal(seats.find(seat => seat.id === 'A1').status, 'sold')
  assert.equal(seats.filter(seat => seat.status === 'available').length, 95)
  await until(() => sql('SELECT COUNT(*) FROM outbox WHERE next_attempt IS NOT NULL') === '0', 'outbox')
  const audit = JSON.parse(sql(`SELECT JSON_OBJECT(
    'orders', (SELECT COUNT(*) FROM orders),
    'paidOwners', (SELECT COUNT(*) FROM seats s JOIN orders o ON o.id=s.order_id
      WHERE s.id='A1' AND o.seat_id=s.id AND o.status='paid'),
    'payments', (SELECT COUNT(*) FROM payments WHERE source='checkout' AND amount=380),
    'events', (SELECT COUNT(*) FROM outbox), 'inbox', (SELECT COUNT(*) FROM inbox),
    'projections', (SELECT COUNT(*) FROM order_projection WHERE status='paid' AND version=2))`))
  assert.deepEqual(audit, { orders: 1, paidOwners: 1, payments: 1, events: 2, inbox: 2, projections: 1 })
  if (env.VERIFY_LIMITS === '1') {
    execFileSync(process.execPath, ['scripts/verify-limits.mjs'], {
      env: { ...env, APP_PORT: new URL(base).port, GATEWAY_CONTAINER: gateway },
      stdio: ['ignore', 2, 2], timeout: 60000,
    })
  }
  // Keep exactly the image exercised by all three replicas for delivery.
  if (env.PACKAGE_SHA) {
    assert.match(env.PACKAGE_SHA, /^[0-9a-f]{40}$/)
    const images = new Set([...restored.values()].map(c =>
      docker('inspect', '--format', '{{.Image}}', c.id)))
    assert.equal(images.size, 1)
    const [image] = images
    docker('tag', image, 'soundstage:' + env.PACKAGE_SHA)
    packagedImage = image
  }
  console.log(JSON.stringify({
    replicas: nodes.size, contenders: attempts.length, conflicts: attempts.length - 1,
    heldByReplica: victim.index, replayedByReplica: survivors.get(retriedBy).index,
    paidByReplica: survivors.get(paidBy).index, killToPaymentMs: paymentMs, killToTicketMs: ticketMs,
    replicasAfterRestart: restored.size, audit,
  }, null, 2))
} catch (error) {
  run('logs', '--tail', '30', 'gateway', 'app')
  throw error
} finally {
  // Compose can remove every tag on a project image, including the SHA tag.
  // A packaging runner keeps its images until the following docker save step.
  run('down', '-v', '--remove-orphans', ...(packagedImage ? [] : ['--rmi', 'local']))
}
if (packagedImage) {
  assert.equal(docker('image', 'inspect', '--format', '{{.Id}}', 'soundstage:' + env.PACKAGE_SHA), packagedImage)
}
