// Recheck the published measurements without starting any services.
import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'

const read = name => JSON.parse(readFileSync(new URL('../benchmarks/scale/' + name + '.json', import.meta.url)))
const before = read('before')
const after = read('after')
const repeat = read('repeat')

const bursts = ['burst', 'burst-repeat'].map(name =>
  JSON.parse(readFileSync(new URL('../benchmarks/endurance/' + name + '.json', import.meta.url))))
for (const r of [before, after, repeat, ...bursts]) {
  assert.equal(r.Mode, 'fresh')
  assert.equal(r.Room.Users, 200000)
  assert.equal(r.TargetRPS, 5200)
  assert.equal(r.Seconds, 30)
  assert.equal(r.Attempts, r.TargetRPS * r.Seconds)
  assert.equal(r.Created + r.Conflicts + r.Errors, r.Attempts)
  assert.equal(r.CreatedRPS, r.Created / r.ElapsedSeconds)
  assert.equal(r.CompletedPerSecond.length, r.Seconds)
  if (r === before) continue
  assert.equal(r.Room.Samples.length, 36)
  for (const s of r.Room.Samples) {
    assert.equal(s.Active, 160000)
    assert.equal(s.LiveActive, s.Active)
    assert.equal(s.Waiting, 40000)
    assert.equal(s.Heartbeats, s.Waiting)
    assert.equal(s.LiveWaiting, s.Waiting)
    assert.equal(s.Sequence, r.Room.Users)
  }
  assert.ok(r.Room.Pass && r.Room.MinSteadyPollsPerUser >= 1 && r.Room.Errors === 0)
  assert.equal(r.MinimumRPS, 5000)
  assert.ok(r.CreatedRPS >= r.MinimumRPS && r.P95ms < 100 && r.ScheduleP95ms < 100)
  if (bursts.includes(r)) {
    assert.ok(r.P99ms < 100 && Math.min(...r.CompletedPerSecond) >= 5000)
    assert.equal(r.Room.ConfiguredRampMS, 20000)
    assert.equal(r.Room.HoldMS, 35000)
    assert.equal(r.Room.Session.Requests, 200000)
    assert.equal(r.Room.Join.Requests, 200000)
  }
  assert.deepEqual(r.HTTPStatuses, { 200: r.Attempts })
  for (const n of [r.Created, r.Orders, r.SeatsClaimed, r.Outbox]) assert.equal(n, r.Attempts)
  for (const n of [r.MissingOrMismatched, r.DuplicateClaims, r.PendingAfterDrain]) assert.equal(n, 0)
  assert.ok(r.Valid && r.MeetsTarget)
  console.log(r.CreatedRPS.toFixed(2), 'holds/s, P95', r.P95ms, 'ms, lowest one-second count', Math.min(...r.CompletedPerSecond))
}

for (const [i, r] of [after, repeat].entries()) {
  const replicas = read('replicas')[i]
  assert.equal(replicas.startUTC, r.Room.StartUTC)
  assert.equal(replicas.servers.length, 3)
  assert.ok(replicas.servers.every(s => s.holds > 0))
  assert.equal(replicas.servers.reduce((sum, s) => sum + s.holds, 0), r.Created)
}

for (const name of ['expiry-before', 'expiry-after']) {
  const r = read(name)
  assert.ok(r.Valid && r.ReservationRun.Valid)
  assert.equal(r.Orders, 15600)
  assert.equal(r.Expired, r.Orders)
  assert.equal(r.SeatsClaimed, 0)
  assert.equal(r.Events, r.Orders * 2)
  assert.equal(r.Receipts, r.Events)
  assert.equal(r.Projections, r.Orders)
  assert.equal(r.PendingAfterDrain, 0)
  assert.equal(r.ObservedReleasesPerSecond, r.Expired / r.FirstDeadlineToReleaseSeconds)
}
const fault = read('cluster')
assert.equal(fault.replicas, 3)
assert.equal(fault.replicasAfterRestart, 3)
assert.equal(fault.contenders - fault.conflicts, 1)
assert.notEqual(fault.heldByReplica, fault.replayedByReplica)
assert.notEqual(fault.heldByReplica, fault.paidByReplica)
assert.deepEqual(fault.audit, { orders: 1, paidOwners: 1, events: 2, inbox: 2, projections: 1 })
console.log('Verified the historical and current bursts, replica totals, expiry waves and failover audit.')
