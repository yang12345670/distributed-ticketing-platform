// Regenerate the static README charts with node scripts/benchmark-charts.mjs.
import { readFileSync, mkdirSync, writeFileSync } from 'node:fs'
import { strict as assert } from 'node:assert'

const root = new URL('../benchmarks/', import.meta.url)
const charts = new URL('charts/', root)
mkdirSync(charts, { recursive: true })

function load(name) {
  const result = JSON.parse(readFileSync(new URL(`reservations/${name}.json`, root), 'utf8'))
  assert.ok(result.Valid && result.Created === 63000 && result.Seconds === 30 && result.TargetRPS === 2100, name)
  return result
}

const baseline = load('baseline')
const optimized = load('distinct')
const mixed = [load('mixed-before-queue-tuning'), load('mixed')]
for (const run of mixed) assert.ok(run.Room.Pass && run.Room.Users === 100000)

const ink = '#142c33', muted = '#485e6d', before = '#5a6b92', after = '#00796f', grid = '#d8e2e6'
const rect = (x, y, w, h, fill, radius = 0) =>
  `<rect x="${x}" y="${y}" width="${w}" height="${h}" rx="${radius}" fill="${fill}"/>`
const text = (x, y, content, size = 17, color = ink, weight = 400, align = 'start') =>
  `<text x="${x}" y="${y}" font-size="${size}" fill="${color}" font-weight="${weight}" text-anchor="${align}">${content}</text>`
const lower = (a, b) => `${((1 - b / a) * 100).toFixed(2)}% lower`

function save(name, title, description, height, body) {
  const svg = [
    `<svg xmlns="http://www.w3.org/2000/svg" width="864" height="${height}" viewBox="0 0 864 ${height}" role="img" aria-labelledby="title desc">`,
    `<title id="title">${title}</title>`,
    `<desc id="desc">${description}</desc>`,
    `<rect x="0.5" y="0.5" width="863" height="${height-1}" rx="14" fill="#f9fbfc" stroke="${grid}"/>`,
    '<g font-family="Arial, Helvetica, sans-serif" style="font-variant-numeric:tabular-nums">',
    text(28, 40, title, 25, ink, 700),
    rect(634, 26, 18, 13, before, 2), text(661, 39, 'Before', 18, ink, 600),
    rect(747, 26, 18, 13, after, 2), text(774, 39, 'After', 18, ink, 600),
    rect(28, 59, 808, 1, grid),
    ...body, '</g>', '</svg>', ''
  ]
  writeFileSync(new URL(`${name}.svg`, charts), svg.join('\n'))
}

// The three percentile pairs share a linear axis, starting at zero.
const latency = []
const descriptions = []
for (let n = 0; n <= 6; n++) {
  const x = 118 + n * 86
  latency.push(rect(x, 83, 1, 206, grid), text(x, 315, n, 16, muted, 400, 'middle'))
}
for (const [i, p] of [50, 95, 99].entries()) {
  const key = `P${p}ms`, a = baseline[key], b = optimized[key]
  const y = 92 + 70 * i
  assert.ok(a <= 6 && a >= b && b >= 0)
  descriptions.push(`P${p} fell from ${a} to ${b} ms.`)
  latency.push(text(28, y + 28, `P${p}`, 20, ink, 700))
  for (const [value, top, color] of [[a, y, before], [b, y + 25, after]]) {
    const width = +(value * 86).toFixed(3)
    latency.push(rect(118, top, width, 18, color, 2),
      text(Math.round(128 + width), top + 15, value.toFixed(3), 17, ink, 600))
  }
  latency.push(text(836, y + 28, lower(a,b), 18, after, 700, 'end'))
}
save('reservation-latency', 'Reservation latency (ms)', descriptions.join(' '), 336, latency)

// Each panel uses a separate linear scale. Place values beside the bars
// so a zero stays zero and even a subpixel duration has a readable label.
function panels(name, title, metrics) {
  const body = [rect(432, 80, 1, 127, grid)]
  const desc = []
  for (const [i, { label, a, b, format, change }] of metrics.entries()) {
    const x = 28 + i * 432
    assert.ok(a > 0 && a >= b && b >= 0)
    desc.push(`${label} fell from ${format(a)} to ${format(b)}.`)
    body.push(text(x, 97, label, 19, ink, 700))
    for (const [value, top, color] of [[a, 115, before], [b, 147, after]]) {
      const width = +(260 * value / a).toFixed(3)
      body.push(rect(x, top, 260, 20, '#e5ebef', 2))
      if (width > 0) body.push(rect(x, top, width, 20, color, Math.min(2, width / 2)))
      body.push(text(x + 376, top + 16, format(value), 18, ink, 600, 'end'))
    }
    body.push(text(x, 202, change ?? lower(a, b), 17, after, 700))
  }
  save(name, title, desc.join(' '), 228, body)
}

panels('event-delivery', 'Event delivery after the load test', [
  { label: 'Pending events at first check', a: baseline.PendingAtEnd, b: optimized.PendingAtEnd,
    format: n => n.toLocaleString('en-US'), change: `${(baseline.PendingAtEnd - optimized.PendingAtEnd).toLocaleString('en-US')} fewer events` },
  { label: 'Time to observe zero pending events', a: baseline.DrainSeconds, b: optimized.DrainSeconds,
    format: n => `${n.toFixed(3)} s`, change: `${(baseline.DrainSeconds - optimized.DrainSeconds).toFixed(2)} s shorter` }
])

const milliseconds = n => `${n.toFixed(3)} ms`
const lag = run => run.Room.SteadyScheduleLag.P95us / 1000
panels('queue-tuning', 'Queue tuning with 100,000 live sessions', [
  { label: 'P95 client poll dispatch delay', a: lag(mixed[0]), b: lag(mixed[1]), format: milliseconds },
  { label: 'P99 reservation HTTP latency', a: mixed[0].P99ms, b: mixed[1].P99ms, format: milliseconds }
])

// The larger workloads have independent axes. Scale each pair from zero
// to the larger observation or target, leaving both printed values visible.
const readScale = name => JSON.parse(readFileSync(new URL(`scale/${name}.json`, root), 'utf8'))
const number = (value, digits = 0) => value.toLocaleString('en-US', {
  minimumFractionDigits: digits, maximumFractionDigits: digits,
})

function comparison(name, title, subtitle, rows) {
  const body = [text(28, 90, subtitle, 17, muted)]
  const desc = [subtitle + '.']
  for (const [i, { label, hint, values, format = n => number(n), target = 0 }] of rows.entries()) {
    const y = 111 + 80 * i
    const span = Math.max(...values, target, 1)
    const width = value => +(350 * value / span).toFixed(3)
    const inkHint = target ? '#89511f' : muted
    if (i > 0) body.push(rect(28, y - 14, 808, 1, grid))
    body.push(text(28, y + 18, label, 19, ink, 700), text(28, y + 44, hint, 16, inkHint))
    for (const [j, value] of values.entries()) {
      assert.ok(Number.isFinite(value) && value >= 0, label)
      const top = y + j * 29
      const w = width(value)
      body.push(rect(337, top, 350, 20, '#e5ebef', 2))
      if (w > 0) body.push(rect(337, top, w, 20, j ? after : before, Math.min(2, w / 2)))
      body.push(text(836, top + 16, format(value), 18, ink, 600, 'end'))
    }
    if (target) {
      const x = 337 + width(target)
      body.push(`<path d="M${x} ${y - 5}v59" stroke="#fff" stroke-width="4"/>`,
        `<path d="M${x} ${y - 5}v59" stroke="${inkHint}" stroke-width="2.5" stroke-dasharray="5 3"/>`)
    }
    desc.push(`${label}, before ${format(values[0])}, after ${format(values[1])}. ${hint}.`)
  }
  save(name, title, desc.join(' '), 105 + 80 * rows.length, body)
}

// The baseline can have a complete recording even if its targets failed.
// Report every reservation attempt in P95, including failed responses.
const scale = ['before', 'after'].map(readScale)
const users = scale[0].Room.Users
for (const r of scale) {
  assert.ok(r.Mode === 'fresh' && r.Room.Users === users && r.Room.Samples.length > 0)
  assert.equal(r.Created + r.Conflicts + r.Errors, r.Attempts)
}
const offered = scale.map(r => `${number(r.TargetRPS)} reservation attempts/s for ${r.Seconds} s`)
const workload = offered[0] === offered[1] ? `Both runs scheduled ${offered[0]}` : `Before ${offered[0]} · After ${offered[1]}`
comparison('scale-comparison', `Mixed load with ${number(users)} sessions`, workload, [
  { label: 'Successful holds per second', hint: 'Target of at least 5,000 TPS', target: 5000,
    values: scale.map(r => r.CreatedRPS), format: n => number(n, 2) },
  { label: 'Reservation HTTP P95', hint: 'All attempts, target below 100 ms', target: 100,
    values: scale.map(r => r.P95ms), format: milliseconds },
  { label: 'Reservation errors', hint: 'Excludes expected seat conflicts',
    values: scale.map(r => r.Errors) },
  { label: 'Queue re-entries', hint: 'Joins beyond the initial population',
    values: scale.map(r => r.Room.Samples.at(-1).Sequence - r.Room.Users) },
])

const expiry = ['expiry-before', 'expiry-after'].map(readScale)
const { Orders, HoldSeconds } = expiry[0]
for (const r of expiry) {
  assert.ok(r.Valid && r.Orders === Orders && r.HoldSeconds === HoldSeconds && r.Expired === Orders)
}
comparison('expiry-comparison', `Expiry of ${number(Orders)} abandoned holds`,
  `Both runs used ${HoldSeconds}-second holds and verified that every seat returned to inventory`, [
    { label: 'Observed releases per second', hint: 'Over the full expiration wave',
      values: expiry.map(r => r.ObservedReleasesPerSecond), format: n => number(n, 2) },
    { label: 'Time to release all seats', hint: 'From the first hold deadline',
      values: expiry.map(r => r.FirstDeadlineToReleaseSeconds), format: n => `${number(n, 3)} s` },
    { label: 'Final release lag', hint: 'From the last hold deadline',
      values: expiry.map(r => r.LastDeadlineToReleaseMS), format: n => `${number(n, 1)} ms` },
  ])

// Match both first runs and both repeats on the fresh-seat workload.
const fresh = [readScale('after'), readScale('repeat'), ...['burst', 'burst-repeat'].map(name =>
  JSON.parse(readFileSync(new URL(`endurance/${name}.json`, root), 'utf8')))]
for (const r of fresh) {
  assert.ok(r.Valid && r.Created === 156000 && r.Seconds === 30 && r.Room.Users === 200000)
}
comparison('burst-comparison', 'Reservation latency on three replicas',
  '200,000 sessions  ·  5,200 attempts/s  ·  156,000 distinct holds per run', [
    { label: 'HTTP P99 · first run', hint: 'Target below 100 ms', target: 100,
      values: [fresh[0].P99ms, fresh[2].P99ms], format: milliseconds },
    { label: 'HTTP P99 · repeat', hint: 'Target below 100 ms', target: 100,
      values: [fresh[1].P99ms, fresh[3].P99ms], format: milliseconds },
    { label: 'Lowest one-second count', hint: 'Across each pair of runs', target: 5000,
      values: [0, 2].map(i => Math.min(...fresh[i].CompletedPerSecond, ...fresh[i+1].CompletedPerSecond)) },
  ])

// Both direct HTTP profiles reuse inventory through the normal expiry worker.
const trials = ['before', 'after'].map(name =>
  JSON.parse(readFileSync(new URL(`endurance/${name}.json`, root), 'utf8')))
const [pilot, sustained] = trials
for (const r of trials) {
  assert.ok(r.Valid && r.Population === 200000 && r.Rate === 5100 && r.HoldSeconds === 8)
}
assert.equal(pilot.Seconds, sustained.Seconds)
assert.equal(sustained.Windows.length, 30)
assert.equal(sustained.Seconds, 1800)
comparison('endurance-comparison', '200,000 sessions with rotating holds',
  `Direct HTTP  ·  ${number(sustained.Rate)} attempts/s  ·  ${sustained.Seconds / 60} minutes per run`, [
    { label: 'Successful holds per second', hint: 'Target ≥ 5,000', target: 5000,
      values: trials.map(r => r.CreatedRPS), format: n => number(n, 2) },
    { label: 'Reservation P95', hint: 'From HTTP request to response',
      values: trials.map(r => r.P95ms), format: milliseconds },
    { label: 'Reservation P99', hint: 'Target below 100 ms', target: 100,
      values: trials.map(r => r.P99ms), format: milliseconds },
    { label: 'Scheduled P99', hint: 'Includes client dispatch delay', target: 100,
      values: trials.map(r => r.ScheduledP99ms), format: milliseconds },
    { label: 'Minutes above the limit', hint: 'HTTP P99 of 100 ms or more',
      values: trials.map(r => r.Windows.filter(w => w.P99ms >= 100).length), format: n => `${n} of 30` },
  ])

function enduranceTimeline(r) {
  const rates = r.Windows.map(w => w.CompletedRPS)
  const latencies = r.Windows.map(w => w.P99ms)
  const slowest = Math.max(...latencies)
  const lowest = Math.min(...rates)
  const target = '#93531a'
  const x = i => +(94 + i * 724 / (r.Windows.length - 1)).toFixed(2)
  const labels = [0, 4, 9, 14, 19, 24, 29]
  const svg = [
    '<svg xmlns="http://www.w3.org/2000/svg" width="864" height="534" viewBox="0 0 864 534" role="img" aria-labelledby="title description">',
    '<title id="title">Thirty minutes of reservation traffic</title>',
    `<desc id="description">Each point covers one minute. The lowest completed rate was ${number(lowest, 2)} holds per second. The highest HTTP P99 was ${milliseconds(slowest)}.</desc>`,
    `<rect x="0.5" y="0.5" width="863" height="533" rx="14" fill="#f9fbfc" stroke="${grid}"/>`,
    '<g font-family="Arial, Helvetica, sans-serif" style="font-variant-numeric:tabular-nums">',
    text(28, 40, 'Thirty minutes of reservation traffic', 25, ink, 700),
    `<path d="M712 33h36" fill="none" stroke="${target}" stroke-width="2.5" stroke-dasharray="6 4"/>`,
    text(758, 39, 'Target', 18, target, 600),
    rect(28, 59, 808, 1, grid),
  ]
  function plot(top, title, summary, values, ticks, goal, color) {
    const y = v => +(top + 131 * (ticks.at(-1) - v) / (ticks.at(-1) - ticks[0])).toFixed(2)
    svg.push(text(28, top - 26, title, 19, ink, 700), text(836, top - 26, summary, 18, color, 700, 'end'))
    for (const v of ticks) {
      const style = v === goal ? `stroke="${target}" stroke-width="2" stroke-dasharray="6 4"` : `stroke="${grid}"`
      svg.push(`<path d="M94 ${y(v)}h724" ${style}/>`, text(78, y(v) + 5, number(v), 15, v === goal ? target : muted, 500, 'end'))
    }
    const pts = values.map((v, i) => {
      assert.ok(v >= ticks[0] && v <= ticks.at(-1), 'Adjust plot bounds to include all observations')
      return `${x(i)},${y(v)}`
    })
    svg.push(`<polyline fill="none" points="${pts.join(' ')}" stroke="${color}" stroke-width="2.5" stroke-linejoin="round"/>`)
    values.forEach((v, i) => svg.push(`<circle cx="${x(i)}" cy="${y(v)}" r="3.8" fill="${color}" stroke="#fff" stroke-width="1.1"><title>Minute ${i + 1} · ${number(v, 3)}</title></circle>`))
    labels.forEach(i => svg.push(text(x(i), top + 157, i + 1, 15, muted, 500, 'middle')))
  }
  const step = Math.max(50, Math.ceil((Math.max(...rates) - 5000) / 75) * 25, Math.ceil((5000 - lowest) / 25) * 25)
  const ticks = [-1, 0, 1, 2, 3].map(i => 5000 + step * i)
  plot(117, 'Completed holds per second', `Minimum  ${number(lowest, 2)}`, rates, ticks, 5000, after)
  const cap = Math.max(125, Math.ceil(slowest / 25) * 25)
  plot(327, 'HTTP P99 in milliseconds', `Maximum  ${milliseconds(slowest)}`, latencies,
    cap === 125 ? [0, 25, 50, 75, 100, 125] : [0, 50, 100, cap], 100, before)
  svg.push(text(456, 514, 'Minute', 16, muted, 600, 'middle'), '</g>', '</svg>', '')
  writeFileSync(new URL('endurance-timeline.svg', charts), svg.join('\n'))
}
enduranceTimeline(sustained)
