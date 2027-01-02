import { act, fireEvent, render, screen } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { expect, test, vi } from 'vitest'
import App from './App'
import type { Order, Queue, Seat } from './api'

const now = () => new Date(Date.now() + 300_000).toISOString()
const held = (): Order => ({
  id: 'one', seatId: 'A1', status: 'held', price: 380, expiresAt: now(),
})
const paid = (): Order => ({ ...held(), id: 'two', seatId: 'A2', status: 'paid', ticketReady: true })

function backend() {
  const db = {
    orders: [] as Order[],
    queue: {admitted: true, position: 0, depth: 0, retryMs: 5000} as Queue,
    seats: [
      {id:'A10', status:'sold'}, {id:'A1', status:'available'}, {id:'A2', status:'held'},
    ] as Seat[],
    issued: 0,
    keys: [] as string[],
    polls: 0,
    reserveError: 0,
    queueLimited: false,
    losePaymentResponse: false,
    authorizations: [] as string[],
  }
  vi.stubGlobal('fetch', async (url: string, options: RequestInit) => {
    const headers = options.headers as Headers
    if (url === '/api/session' && options.method === 'POST') {
      db.issued++
      return Response.json({token: 'user'})
    }
    if (url === '/api/event') return Response.json({
      title: 'Tidal Echoes', date: '2027-09-18T19:30:00+08:00', venue: 'Shanghai', price: 380, seats: db.seats,
    })
    const authorization = headers.get('Authorization') || ''
    db.authorizations.push(authorization)
    if (authorization !== 'Bearer user') return Response.json({error:'Invalid session'}, {status: 401})
    if (url === '/api/queue') {
      db.polls++
      if (db.queueLimited) return Response.json({error:'Queue busy'}, {status:429, headers:{'Retry-After':'5'}})
      return Response.json(db.queue)
    }
    if (url === '/api/orders') {
      if (options.method === 'GET') return Response.json(db.orders)
      db.keys.push(headers.get('Idempotency-Key') || '')
      if (db.reserveError === 429) return Response.json({error:'Please wait 3s'}, {status:429, headers:{'Retry-After':'3'}})
      if (db.reserveError === 503) throw new TypeError('network failure')
      if (db.reserveError) return Response.json({error:'Seat unavailable'}, {status: db.reserveError})
      const order = { ...held(), ...JSON.parse(String(options.body)) }
      db.orders.unshift(order)
      return Response.json(order)
    }
    if (url === '/api/orders/one/pay' || url === '/api/orders/one/cancel') {
      const order = db.orders[0]
      order.status = url.endsWith('/pay') ? 'paid' : 'cancelled'
      order.ticketReady = false
      if (db.losePaymentResponse) throw new TypeError('connection reset')
      return Response.json(order)
    }
    throw new Error('unexpected endpoint ' + url)
  })
  return db
}

const seat = () => screen.findByRole('button', {name: 'Row A, Seat 1, Available'})
const button = (name: string) => screen.getByRole('button', {name})
const refresh = () => fireEvent.focus(window)

test('waits for admission and respects retryMs without allowing early reservations', async () => {
  vi.useFakeTimers()
  const db = backend()
  db.queue = {admitted: false, position: 4, depth: 9, retryMs: 1200}
  await act(async () => { render(<App/>) })
  expect(screen.getByText('Waiting room')).toBeVisible()
  expect(screen.getByText('4')).toBeVisible()
  expect(button('Hold seat')).toBeDisabled()
  expect(screen.queryByText('Choose your seat')).toBeNull()
  db.queue.admitted = true
  await act(() => vi.advanceTimersByTimeAsync(1199))
  expect(db.polls).toBe(1)
  await act(() => vi.advanceTimersByTimeAsync(1))
  expect(button('Row A, Seat 1, Available')).toBeEnabled()
  expect(db.polls).toBe(2)
})

test('chooses one available seat, restores the hold on reload, pays and waits for ticket issuance', async () => {
  const user = userEvent.setup()
  const db = backend()
  const page = render(<App/>)
  await seat()
  expect(button('Row A, Seat 2, Held')).toBeDisabled()
  expect(button('Row A, Seat 10, Sold')).toBeDisabled()
  expect(button('Hold seat')).toBeDisabled()
  await user.click(await seat())
  await user.click(button('Row A, Seat 1, Selected'))
  expect(button('Hold seat')).toBeDisabled()
  await user.click(await seat())
  await user.click(button('Hold seat'))
  await screen.findByText('Checkout')
  expect(db.keys[0]).toMatch(/^[0-9a-f]{32}$/)
  expect(db.orders[0].seatId).toBe('A1')
  page.unmount()
  render(<App/>)
  await screen.findByText('Checkout')
  expect(db.issued).toBe(1)
  expect(db.authorizations.every(a => a === 'Bearer user')).toBe(true)
  await user.click(button('Simulate payment'))
  expect(await screen.findByText(/Issuing your ticket/)).toBeVisible()
  expect(screen.queryByText('Digital ticket')).toBeNull()
  db.orders[0].ticketReady = true
  refresh()
  expect(await screen.findByText('Digital ticket')).toBeVisible()
  await user.click(button('Buy another ticket'))
  expect(await seat()).toBeEnabled()
})

test('refresh reconciles a paid order after connection loss during payment', async () => {
  const db = backend()
  db.orders = [held()]
  db.losePaymentResponse = true
  render(<App/>)
  fireEvent.click(await screen.findByText('Simulate payment'))
  expect(await screen.findByText('Payment successful')).toBeVisible()
  expect(screen.queryByText('Cancel reservation')).toBeNull()
})

test('a past ticket cannot cancel or pay a different active hold', async () => {
  const db = backend()
  db.orders = [held(), paid()]
  const user = userEvent.setup()
  render(<App/>)
  await screen.findByText('Checkout')
  await user.click(button('My orders'))
  await user.click(button('View ticket'))
  expect(await screen.findByText('Digital ticket')).toBeVisible()
  expect(screen.queryByText('Cancel reservation')).toBeNull()
  expect(screen.queryByText('Simulate payment')).toBeNull()
  await user.click(button('Back to checkout'))
  await user.click(button('Cancel reservation'))
  expect(await seat()).toBeEnabled()
  expect(db.orders.map(o => o.status)).toEqual(['cancelled', 'paid'])
})

test('counts down using the current time, then restores inventory on server expiry', async () => {
  vi.useFakeTimers()
  const db = backend()
  await act(async () => { render(<App/>) })
  await act(() => vi.advanceTimersByTimeAsync(65000))
  fireEvent.click(button('Row A, Seat 1, Available'))
  await act(async () => { fireEvent.click(button('Hold seat')) })
  expect(screen.getByText('5:00')).toBeVisible()
  await act(() => vi.advanceTimersByTimeAsync(299000))
  expect(screen.getByText('0:01')).toBeVisible()
  db.orders[0].status = 'expired'
  await act(() => vi.advanceTimersByTimeAsync(1000))
  expect(screen.getByText(/Your hold expired/)).toBeVisible()
  expect(button('Row A, Seat 1, Available')).toBeEnabled()
  expect(screen.queryByText('Simulate payment')).toBeNull()
})

test('losing a seat to another buyer clears selection and refreshes the map', async () => {
  const db = backend()
  db.reserveError = 409
  render(<App/>)
  fireEvent.click(await seat())
  db.seats[1].status = 'sold'
  fireEvent.click(button('Hold seat'))
  expect(await screen.findByText('Seat unavailable')).toBeVisible()
  expect(await screen.findByRole('button', {name: 'Row A, Seat 1, Sold'})).toBeDisabled()
  expect(button('Hold seat')).toBeDisabled()
})

test('retries an uncertain reservation with the same idempotency key', async () => {
  const db = backend()
  db.reserveError = 503
  render(<App/>)
  fireEvent.click(await seat())
  await act(async () => { fireEvent.click(button('Hold seat')) })
  db.reserveError = 0
  fireEvent.click(button('Hold seat'))
  expect(await screen.findByText('Checkout')).toBeVisible()
  expect(db.keys).toHaveLength(2)
  expect(db.keys[1]).toEqual(db.keys[0])
})

test('invalid stored sessions can be replaced on retry', async () => {
  const db = backend()
  localStorage.setItem('soundstage.session', 'invalid')
  render(<App/>)
  expect(await screen.findByText('Invalid session')).toBeVisible()
  fireEvent.click(button('Retry'))
  expect(await seat()).toBeEnabled()
  expect(db.issued).toBe(1)
  expect(localStorage.getItem('soundstage.session')).toEqual('user')
})

test('multi-letter venue rows keep the row and seat number separate', async () => {
  const db = backend()
  db.seats = [{id: 'ABC9', status: 'available'}, {id: 'AB12', status: 'sold'}]
  render(<App/>)
  const choice = await screen.findByRole('button', {name: 'Row ABC, Seat 9, Available'})
  expect(choice).toHaveTextContent('9')
  expect(button('Row AB, Seat 12, Sold')).toBeDisabled()
  fireEvent.click(choice)
  expect(screen.getByText('Row ABC, Seat 9')).toBeVisible()
})

test('honors the read cooldown even on focus and manual refresh', async () => {
  vi.useFakeTimers()
  const db = backend()
  db.queueLimited = true
  await act(async () => { render(<App/>) })
  expect(screen.getByText('Queue busy')).toBeVisible()
  db.queueLimited = false
  refresh()
  fireEvent.click(button('Retry'))
  await act(() => vi.advanceTimersByTimeAsync(4999))
  expect(db.polls).toBe(1)
  await act(() => vi.advanceTimersByTimeAsync(1))
  expect(db.polls).toBe(2)
  expect(button('Row A, Seat 1, Available')).toBeEnabled()
})

test('preserves selection and key through a write cooldown without replaying a POST', async () => {
  vi.useFakeTimers()
  const db = backend()
  db.reserveError = 429
  await act(async () => { render(<App/>) })
  fireEvent.click(button('Row A, Seat 1, Available'))
  await act(async () => { fireEvent.click(button('Hold seat')) })
  expect(screen.getByText('Please wait 3s')).toBeVisible()
  expect(button('Row A, Seat 1, Selected')).toBeVisible()
  db.reserveError = 0
  await act(() => vi.advanceTimersByTimeAsync(2999))
  expect(button('Please wait…')).toBeDisabled()
  await act(() => vi.advanceTimersByTimeAsync(1))
  expect(button('Hold seat')).toBeEnabled()
  expect(db.keys).toHaveLength(1)
  await act(async () => { fireEvent.click(button('Hold seat')) })
  expect(db.keys).toEqual([db.keys[0], db.keys[0]])
  expect(screen.getByText('Checkout')).toBeVisible()
})
