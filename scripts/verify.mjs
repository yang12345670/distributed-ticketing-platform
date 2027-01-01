// Run from the repository root after npm ci in web/ and installing Chromium.
// All destructive fault injection is confined to this newly created project.
import { execFileSync } from 'node:child_process'
import { randomBytes } from 'node:crypto'
import assert from 'node:assert/strict'
import { setTimeout as wait } from 'node:timers/promises'

const project = 'ticket-check-' + randomBytes(6).toString('hex')
const env = { ...process.env, APP_PORT: '0', HOLD_SECONDS: '12', QUEUE_MAX_ACTIVE: '1' }
function compose(...args) {
  const cmd = env.COMPOSE_BIN ? [env.COMPOSE_BIN] : ['docker', 'compose']
  return execFileSync(cmd[0], [...cmd.slice(1), '-f', 'compose.yaml', '-p', project, ...args],
    { env, encoding: 'utf8', stdio: ['ignore', args[0] === 'port' ? 'pipe' : 'inherit', 'inherit'] })
}

let base, token
async function api(path, method = 'GET', data) {
  const res = await fetch(base + '/api/' + path, {
    method, headers: { Authorization: 'Bearer ' + token, 'Content-Type': 'application/json' },
    body: JSON.stringify(data), signal: AbortSignal.timeout(5000),
  })
  const result = await res.json()
  assert.equal(res.status, 200, JSON.stringify(result))
  return result
}

async function eventually(check, name) {
  const deadline = Date.now() + 90000
  let lastError
  do {
    try {
      if (await check()) return
    } catch (e) { lastError = e }
    await wait(500)
  } while (Date.now() < deadline)
  throw new Error(name + ' timed out', { cause: lastError })
}

try {
  compose('run', '--rm', '--build', 'integration')
  compose('up', '-d', '--build', '--wait', 'app')
  base = 'http://' + compose('port', 'app', '8080').trim()
  await eventually(() => api('health'), 'startup')
  compose('stop', 'kafka')
  token = (await api('session', 'POST')).token
  assert((await api('queue')).admitted)
  const order = await api('orders', 'POST', {seatId: 'H12'})
  const paid = await api('orders/' + order.id + '/pay', 'POST')
  assert.equal(paid.status, 'paid')
  assert.equal(paid.ticketReady, false)
  const inventory = await api('event')
  assert.equal(inventory.seats.find(s => s.id === 'H12').status, 'sold')
  compose('restart', 'app')
  // Docker may allocate a new ephemeral host port after a restart.
  base = 'http://' + compose('port', 'app', '8080').trim()
  await eventually(() => api('health'), 'API restart')
  assert.equal((await api('orders'))[0].ticketReady, false)
  const started = performance.now()
  compose('start', 'kafka')
  await eventually(async () => (await api('orders'))[0]?.ticketReady, 'ticket recovery')
  console.log('Broker start to visible ticket (ms):', Math.round(performance.now() - started))
  const history = await api('orders')
  assert.equal(history.length, 1)
  assert.equal(history[0].id, paid.id)
  assert.equal(history[0].status, 'paid')
  assert.deepEqual(await api('event'), inventory)
  console.log('Passed: Kafka outage, server restart, ticket recovery and inventory comparison')
  execFileSync(process.execPath, ['web/e2e.mjs'], {env: {...env, E2E_URL: base}, stdio: 'inherit'})
} catch (error) {
  compose('logs', '--tail', '40', 'app')
  throw error
} finally {
  compose('--profile', 'test', 'down', '-v', '--remove-orphans', '--rmi', 'local')
}
