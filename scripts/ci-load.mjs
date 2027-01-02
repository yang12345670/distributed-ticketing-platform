// Exercise the real HTTP, Redis, MySQL and Kafka paths on an isolated runner.
import assert from 'node:assert/strict'
import { execFileSync, spawn } from 'node:child_process'
import { randomBytes } from 'node:crypto'
import { once } from 'node:events'
import { mkdtempSync, rmSync } from 'node:fs'
import { createServer } from 'node:net'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { setTimeout as wait } from 'node:timers/promises'

async function freePort() {
  const server = createServer()
  server.listen(0, '127.0.0.1')
  await once(server, 'listening')
  const { port } = server.address()
  await new Promise(resolve => server.close(resolve))
  return port
}
const project = 'ticket-ci-' + randomBytes(6).toString('hex')
const temp = mkdtempSync(join(tmpdir(), project + '-'))
const env = { ...process.env }
const compose = env.COMPOSE_BIN ? [env.COMPOSE_BIN] : ['docker', 'compose']
function run(...args) {
  return execFileSync(compose[0], [...compose.slice(1), '-p', project, '-f', 'compose.yaml', '-f', 'compose.ci.yaml', ...args],
    { env, encoding: 'utf8', stdio: ['ignore', args[0] === 'port' ? 'pipe' : 2, 2] })?.trim()
}
const server = join(temp, 'server')
const driver = join(temp, 'resload')
let app
try {
  for (const [path, target] of [[server, './cmd/server'], [driver, './cmd/resload']]) {
    execFileSync('go', ['build', '-o', path, target], { stdio: ['ignore', 2, 2] })
  }
  env.CI_BROKER_PORT = String(await freePort())
  run('up', '-d', '--wait', 'mysql', 'redis', 'kafka')
  const port = String(await freePort())
  Object.assign(env, {
    MYSQL_DSN: 'ticket:ticket@tcp(' + run('port', 'mysql', '3306') + ')/ci_load',
    REDIS_ADDR: run('port', 'redis', '6379'), HTTP_ADDR: '127.0.0.1:' + port,
    KAFKA_ADDR: '127.0.0.1:' + env.CI_BROKER_PORT, KAFKA_TOPIC: project,
    HOLD_SECONDS: '3', QUEUE_MAX_ACTIVE: '4000', QUEUE_RATE: '1000',
    MYSQL_POOL_SIZE: '12', RESERVATION_BATCH_MS: '12', REDIS_BATCH_US: '500', RATE_LIMIT_PROFILE: 'benchmark',
    RECONCILE_INTERVAL_SECONDS: '2', METRICS_ENABLED: '1',
  })
  app = spawn(server, [], { env, stdio: ['ignore', 2, 2] })
  const deadline = Date.now() + 45000
  for (;;) {
    assert.equal(app.exitCode, null, 'Server stopped before the test')
    const ok = await fetch('http://' + env.HTTP_ADDR + '/api/health', { signal: AbortSignal.timeout(1500) })
      .then(async r => r.ok && (await r.json()).ok).catch(() => false)
    if (ok) break
    assert.ok(Date.now() < deadline, 'Server startup timed out')
    await wait(250)
  }
  let data
  try {
    data = execFileSync(driver, ['-mode', 'soak', '-port', port, '-rate', '400', '-min-rps', '380',
      '-seconds', '30', '-hold', '3s', '-population', '5000', '-max-active', '4000', '-inventory', '4000', '-drain', '60s'],
    { env, encoding: 'utf8', stdio: ['ignore', 'pipe', 2], timeout: 180000 })
  } catch (error) {
    if (error.stdout) process.stdout.write(error.stdout)
    throw new Error(error.message)
  }
  process.stdout.write(data)
  const result = JSON.parse(data)
  assert.ok(result.Valid && result.MeetsTarget && result.Created === 12000)
  assert.equal(result.Audit.Receipts, 24000)
  const check = JSON.parse(execFileSync(server, ['reconcile'], { env, encoding: 'utf8', timeout: 60000 }))
  assert.equal(check.orders, 12000)
  assert.equal(check.pending, 0)
  console.error('Reconciled', check.orders, 'orders after the load test')
} finally {
  if (app && app.exitCode === null && app.signalCode === null) {
    const exit = once(app, 'exit')
    app.kill('SIGTERM')
    const timer = setTimeout(() => app.kill('SIGKILL'), 20000)
    await exit.finally(() => clearTimeout(timer))
  }
  if (env.CI_BROKER_PORT) run('down', '-v', '--remove-orphans')
  rmSync(temp, { recursive: true })
}
