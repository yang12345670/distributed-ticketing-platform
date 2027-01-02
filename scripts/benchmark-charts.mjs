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
