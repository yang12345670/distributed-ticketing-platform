// Inject one failure at a time into an isolated Compose project. No service
// selected by another project or by a user-provided container ID is touched.
import { execFileSync } from 'node:child_process'
import { randomBytes } from 'node:crypto'
import assert from 'node:assert/strict'
import { setTimeout as sleep } from 'node:timers/promises'

const project = 'ticket-ha-' + randomBytes(7).toString('hex')
const command = process.env.COMPOSE_BIN ? [process.env.COMPOSE_BIN] : ['docker', 'compose']
const env = { ...process.env, APP_PORT: '0', MYSQL_BOOTSTRAP_MEMBER: '', HOLD_SECONDS: '300' }
function run(...args) {
  const capture = ['port', 'exec', 'ps'].includes(args[0])
  return execFileSync(command[0], [...command.slice(1), '-p', project, '-f', 'compose.yaml',
    '-f', 'compose.cluster.yaml', '-f', 'compose.ha.yaml', ...args],
  { env, encoding: 'utf8', stdio: ['ignore', capture ? 'pipe' : 2, capture ? 'pipe' : 2],
    timeout: capture ? 30000 : 420000 })?.trim()
}

async function until(label, test, timeout = 90000) {
  const end = performance.now() + timeout
  let error
  do {
    try {
      const ok = await test()
      if (ok) return ok
    } catch (e) { error = e }
    await sleep(500)
  } while (performance.now() < end)
  throw new Error('Timed out waiting for ' + label, { cause: error })
}

const commandOn = (host, ...args) => run('exec', '-T', host, ...args)
const service = name => name.replace(/-1$/, '')
const sql = (host, query) => commandOn(service(host), 'bash', '-ec',
  'MYSQL_PWD="$MYSQL_ROOT_PASSWORD" mysql -uroot -NBr -e "$1"', 'verify', query)
const dbs = ['mysql-1', 'mysql-2', 'mysql-3']
function mysqlPrimary(host, expected) {
  const state = sql(host, "SELECT MEMBER_HOST,MEMBER_ROLE FROM performance_schema.replication_group_members WHERE MEMBER_STATE='ONLINE'")
  const rows = state.split('\n').map(row => row.split('\t'))
  const writers = rows.filter(([, role]) => role === 'PRIMARY')
  return rows.length === expected && writers.length === 1 && writers[0][0]
}
function redisPrimary() {
  const owners = [1, 2, 3].map(i => commandOn('sentinel-' + i, 'redis-cli', '-p', '26379',
    'SENTINEL', 'get-master-addr-by-name', 'soundstage').split('\n')[0])
  return /^redis-[123]$/.test(owners[0]) && new Set(owners).size === 1 && owners[0]
}
const redis = (host, ...args) => commandOn(service(host), 'redis-cli', ...args)
const synced = (primary, n) => redis(primary, 'info', 'replication').includes('connected_slaves:' + n)
function kafkaPartitions(host, expected) {
  const description = commandOn(service(host), '/opt/kafka/bin/kafka-topics.sh', '--bootstrap-server',
    'localhost:9092', '--describe', '--topic', 'ticketing.orders.v1')
  if (!description.includes('ReplicationFactor: 3') || !description.includes('min.insync.replicas=2')) return
  const rows = [...description.matchAll(/Partition:\s+(\d+)\s+Leader:\s+(\d+)\s+Replicas:\s+([\d,]+)\s+Isr:\s+([\d,]+)/g)]
  if (rows.length !== 3) return
  const leaders = []
  for (const [, partition, leader, copies, isr] of rows) {
    const replicas = isr.split(',')
    if (new Set(copies.split(',')).size !== 3 || replicas.length !== expected || !replicas.includes(leader)) return
    leaders[Number(partition)] = Number(leader)
  }
  return leaders
}

// Match kafka-go's Hash balancer for an order ID. Exercise the partition
// whose leader we actually stop rather than assuming a particular broker.
function partitionOf(orderID) {
  let hash = 0x811c9dc5
  for (const byte of Buffer.from(orderID)) hash = Math.imul(hash ^ byte, 0x01000193)
  return Math.abs(hash % 3)
}

let base
async function api(path, token, method = 'GET', body) {
  const result = await fetch(base + '/api/' + path, {
    method, body: JSON.stringify(body), signal: AbortSignal.timeout(5000),
    headers: { 'Content-Type': 'application/json', Authorization: 'Bearer ' + (token || ''), 'Idempotency-Key': 'checkout' },
  })
  assert.equal(result.status, 200, method + ' ' + path + ' returned ' + result.status)
  return result.json()
}
async function buyer() {
  const { token } = await api('session', null, 'POST')
  assert.equal((await api('queue', token)).admitted, true)
  return token
}
async function hold(token, seatId) {
  const order = await api('orders', token, 'POST', { seatId })
  assert.equal(order.status, 'held')
  assert.equal(order.seatId, seatId)
  return order
}
async function pay(token, order) {
  const paid = await api('orders/' + order.id + '/pay', token, 'POST')
  assert.equal(paid.id, order.id)
  assert.equal(paid.status, 'paid')
  await until('visible ticket', async () => {
    const list = await api('orders', token)
    return list.length === 1 && list[0].id === order.id && list[0].ticketReady
  })
}

const elapsed = start => Math.round(performance.now() - start)
const result = {}
try {
  run('up', '--wait', '-d', '--build', 'gateway')
  base = 'http://' + run('port', 'gateway', '8080')
  const apps = () => run('ps', '--status', 'running', '-q', 'app').split('\n').sort()
  const initial = apps()
  assert.equal(initial.length, 3)
  await until('API health', async () => (await api('health')).ok)
  await until('three in-sync Kafka replicas', () => kafkaPartitions('kafka-1', 3))

  const writer = await until('three MySQL members', () => mysqlPrimary('mysql-1', 3))
  assert.ok(dbs.includes(writer))
  const survivor = dbs.find(host => host !== writer)
  const customer = await buyer()
  const original = await hold(customer, 'A1')
  // Stop the writer after the hold was acknowledged. Reuse the exact key
  // and session against the elected writer, then finish payment.
  const dbStart = performance.now()
  run('kill', '-s', 'KILL', service(writer))
  const promoted = await until('new MySQL primary', () => mysqlPrimary(survivor, 2))
  assert.notEqual(promoted, writer)
  const electionMs = elapsed(dbStart)
  await until('healthy API after database election', async () => (await api('health')).ok)
  // A database election can outlast the 20-second admission lease. The
  // reservation endpoint requires current admission even for a replay.
  assert.equal((await api('queue', customer)).admitted, true)
  assert.deepEqual(await hold(customer, 'A1'), original)
  await pay(customer, original)
  result.mysql = { writer, promoted, electionMs, ticketMs: elapsed(dbStart) }
  run('start', service(writer))
  await until('MySQL rejoin', () => dbs.every(h => mysqlPrimary(h, 3) === promoted))
  assert.equal(sql(writer, 'SELECT @@GLOBAL.super_read_only'), '1')

  const master = await until('Sentinel quorum', redisPrimary)
  await until('two Redis replicas', () => synced(master, 2))
  const holder = await buyer()
  const peers = ['redis-1', 'redis-2', 'redis-3'].filter(h => h !== master)
  const lease = ['ZSCORE', 'ticket:queue:{room}:active', holder.split('.')[0]]
  await until('replicated admission', () => peers.every(h => Number(redis(h, ...lease)) > 0))
  const cacheStart = performance.now()
  run('kill', '-s', 'KILL', service(master))
  const next = await until('Sentinel promotion', () => {
    const leader = redisPrimary()
    return leader && leader !== master && leader
  })
  const promotionMs = elapsed(cacheStart)
  assert.equal(redis(next, 'ROLE').split('\n')[0], 'master')
  await until('healthy API after Sentinel promotion', async () => (await api('health')).ok)
  // No second queue request is issued. The admission must have survived.
  const claim = await hold(holder, 'A2')
  await pay(holder, claim)
  result.redis = { master, promoted: next, promotionMs, ticketMs: elapsed(cacheStart), preservedAdmission: true }
  run('start', service(master))
  await until('Redis rejoin', () => synced(next, 2) && redis(master, 'info', 'replication').includes('master_link_status:up'))

  const payer = await buyer()
  const last = await hold(payer, 'A3')
  const partition = partitionOf(last.id)
  const leaders = await until('Kafka leader', () => kafkaPartitions('kafka-1', 3))
  const stopped = leaders[partition]
  const live = stopped === 1 ? 'kafka-2' : 'kafka-1'
  const brokerStart = performance.now()
  run('kill', '-s', 'KILL', service('kafka-' + stopped))
  await pay(payer, last)
  const ticketMs = elapsed(brokerStart)
  const elected = await until('two in-sync replicas per partition', () => kafkaPartitions(live, 2))
  assert.notEqual(elected[partition], stopped)
  result.kafka = { partition, stopped, elected: elected[partition], ticketMs, inSyncDuringOutage: 2 }
  run('start', service('kafka-' + stopped))
  await until('full topic replication', () => kafkaPartitions(live, 3))
  result.kafka.inSyncAfterRestart = 3

  const audit = host => JSON.parse(sql(host, `SELECT JSON_OBJECT(
    'orders', (SELECT COUNT(*) FROM ticket.orders),
    'paid', (SELECT COUNT(*) FROM ticket.orders o JOIN ticket.seats s ON s.id=o.seat_id AND s.order_id=o.id WHERE o.status='paid'),
    'payments', (SELECT COUNT(*) FROM ticket.payments),
    'events', (SELECT COUNT(*) FROM ticket.outbox),
    'pending', (SELECT COUNT(*) FROM ticket.outbox WHERE next_attempt IS NOT NULL),
    'receipts', (SELECT COUNT(*) FROM ticket.inbox),
    'tickets', (SELECT COUNT(*) FROM ticket.order_projection WHERE status='paid' AND version=2))`))
  const expected = { orders: 3, paid: 3, payments: 3, events: 6, pending: 0, receipts: 6, tickets: 3 }
  await until('matching inventory and event receipts across all MySQL members', () => {
    for (const host of dbs) assert.deepEqual(audit(host), expected)
    return true
  })
  assert.deepEqual(apps(), initial)
  const seats = (await api('event')).seats
  assert.equal(seats.filter(s => s.status === 'available').length, 93)
  assert.deepEqual(seats.filter(s => s.status === 'sold').map(s => s.id), ['A1', 'A2', 'A3'])
  result.audit = { ...audit(promoted), matchingMembers: dbs.length, appReplicas: initial.length, available: 93 }
  console.log(JSON.stringify(result, null, 2))
} catch (err) {
  run('logs', '--tail', '12', 'app', 'mysql-group', 'sentinel-1')
  throw err
} finally {
  run('down', '--timeout', '6', '-v', '--remove-orphans', '--rmi', 'local')
}
