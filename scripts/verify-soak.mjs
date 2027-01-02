// Validate the committed client reports, independent of their pass/fail flags.
// This check does not start a server or run a workload.
import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'

const sum = values => values.reduce((a, b) => a + b, 0)
function verify(name, seconds) {
  const r = JSON.parse(readFileSync(new URL(`../benchmarks/endurance/${name}.json`, import.meta.url)))
  const n = seconds * 5100
  assert.equal(r.Seconds, seconds)
  assert.equal(r.Population, 200000)
  assert.equal(r.MaxActive, 160000)
  assert.equal(r.Inventory, 124800)
  assert.equal(r.HoldSeconds, 8)
  assert.equal(r.Rate, 5100)
  assert.equal(r.MinimumRPS, 5000)
  assert.equal(r.Attempts, n)
  assert.equal(r.Created, n)
  assert.equal(r.Errors, 0)
  assert.deepEqual(r.HTTPStatuses, { 200: n })
  assert.ok(r.ElapsedSeconds >= seconds - 1 / r.Rate && r.ElapsedSeconds < seconds + 4)
  assert.equal(r.CreatedRPS, n / r.ElapsedSeconds)
  assert.ok(r.P50ms > 0 && r.P50ms <= r.P95ms && r.P95ms <= r.P99ms && r.P99ms <= r.ScheduledP99ms)
  const room = r.Room
  assert.ok(room.Pass && r.Valid)
  assert.equal(room.Errors, 0)
  assert.equal(room.Users, r.Population)
  assert.equal(room.MaxActive, r.MaxActive)
  assert.equal(room.Session.Requests, r.Population)
  assert.equal(room.Join.Requests, r.Population)
  assert.ok(room.MinSteadyPollsPerUser > 0)
  assert.ok(room.SteadyPoll.Requests >= room.MinSteadyPollsPerUser * r.Population)
  assert.equal(room.HoldMS, (seconds + 5) * 1000)
  assert.ok(room.Samples.length >= seconds + 5)
  for (const [i, sample] of room.Samples.entries()) {
    const { ElapsedMS, ...occupancy } = sample
    assert.ok(Math.abs(ElapsedMS - i * 1000) < 1000)
    assert.deepEqual(occupancy, {
      Waiting: 40000, Heartbeats: 40000, LiveWaiting: 40000,
      Active: 160000, LiveActive: 160000, Sequence: 200000,
    })
  }
  assert.ok(room.Samples.at(-1).ElapsedMS >= room.HoldMS)
  const { DrainSeconds, ...audit } = r.Audit
  assert.ok(DrainSeconds >= 0 && DrainSeconds <= 120)
  assert.deepEqual(audit, {
    Orders: n, Expired: n, Seats: 124896, Occupied: 0, Payments: 0,
    Events: 2 * n, Receipts: 2 * n, Projections: n, Mismatches: 0, Pending: 0, Active: 0,
  })
  assert.equal(r.SecondsCompleted.length, seconds)
  assert.ok(r.SecondsCompleted.every(x => Number.isSafeInteger(x) && x >= 0))
  assert.ok(sum(r.SecondsCompleted) <= n)
  assert.equal(r.Windows.length, Math.ceil(seconds / 60))
  let meets = r.CreatedRPS >= 5000 && r.P99ms < 100 && r.ScheduledP99ms < 100
  for (const [i, w] of r.Windows.entries()) {
    assert.equal(w.StartSecond, i * 60)
    assert.equal(w.Seconds, Math.min(60, seconds - i * 60))
    assert.equal(w.Successes, w.Seconds * r.Rate)
    assert.equal(w.Errors, 0)
    const completed = sum(r.SecondsCompleted.slice(w.StartSecond, w.StartSecond + w.Seconds))
    assert.equal(w.Completions, completed)
    assert.equal(w.CompletedRPS, completed / w.Seconds)
    assert.ok(w.P95ms > 0 && w.P95ms <= w.P99ms && w.P99ms <= w.ScheduledP99ms)
    meets &&= w.CompletedRPS >= 5000 && w.P99ms < 100 && w.ScheduledP99ms < 100
  }
  assert.equal(r.MeetsTarget, meets)
  if (seconds === 1800) {
    assert.ok(r.CreatedRPS >= 5000 && r.Windows.every(w => w.CompletedRPS >= 5000), 'Missed throughput target')
  }
  console.log(`${name} · ${n} orders · ${r.CreatedRPS.toFixed(2)} holds/s · ${r.P99ms} ms P99 · strict per-minute target ${meets ? 'met' : 'missed'}`)
  return meets
}

verify('gateway-trial', 120)
verify('pilot', 150)
verify('before', 1800)
const latestPassed = verify('after', 1800)
if (!latestPassed && process.env.GITHUB_ACTIONS === 'true') {
  console.warn('::warning title=Recorded endurance latency::The 30-minute test met the throughput goal but missed the 100 ms P99 target. See benchmarks/endurance/README.md.')
}
if (!process.argv.includes('--evidence')) {
  assert.ok(latestPassed, 'The latest 30-minute run missed the combined throughput and P99 target')
}
