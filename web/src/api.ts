export interface Seat {
  id: string
  status: 'available' | 'held' | 'sold'
}

export interface Concert {
  title: string
  date: string
  venue: string
  seats: Seat[]
  price: number
}

export interface Queue {
  admitted: boolean
  position: number
  depth: number
  retryMs: number
}

export interface Order {
  id: string
  seatId: string
  status: 'held' | 'cancelled' | 'expired' | 'paid'
  ticketReady?: boolean
  expiresAt: string
  price: number
}

export class ApiError extends Error {
  constructor(public readonly status: number, message: string, public readonly retryAfterMs = 1000) {
    super(message)
  }
}

async function request<T>(path: string, token?: string, method = 'GET', body?: object, key?: string): Promise<T> {
  const headers = new Headers()
  if (token) headers.set('Authorization', 'Bearer ' + token)
  if (key) headers.set('Idempotency-Key', key)
  if (body) headers.set('Content-Type', 'application/json')
  const response = await fetch('/api/' + path, {
    method, headers, body: JSON.stringify(body), signal: AbortSignal.timeout(10000),
    cache: 'no-store',
  })
  if (!response.ok) {
    const error = await response.json().catch(() => ({}))
    const seconds = Number(response.headers.get('Retry-After'))
    const retryAfterMs = Number.isInteger(seconds) && seconds > 0 && seconds <= 300 ? seconds * 1000 : 1000
    throw new ApiError(response.status, error?.error || 'Request failed. Please try again later.', retryAfterMs)
  }
  return response.json()
}

const sessionKey = 'soundstage.session'
let temporaryToken: Promise<string> | undefined

export async function session(): Promise<string> {
  try {
    const token = localStorage.getItem(sessionKey)
    if (token) return token
  } catch { /* Storage can be disabled in private browsing. */ }
  if (!temporaryToken) {
    // Reload/focus events during startup must join the same waiting room entry.
    temporaryToken = request<{token: string}>('session', undefined, 'POST')
      .then(({ token }) => {
        try { localStorage.setItem(sessionKey, token) } catch { /* In-memory session only. */ }
        return token
      })
      .catch(error => {
        temporaryToken = undefined
        throw error
      })
  }
  return temporaryToken
}

export function resetSession() {
  temporaryToken = undefined
  try { localStorage.removeItem(sessionKey) } catch { /* In-memory session only. */ }
}

export const concert = () => request<Concert>('event')
export const queue = (token: string) => request<Queue>('queue', token)
export const orders = (token: string) => request<Order[]>('orders', token)
export const reserve = (token: string, seatId: string, key: string) =>
  request<Order>('orders', token, 'POST', {seatId}, key)
export const changeOrder = (token: string, id: string, action: 'pay' | 'cancel') =>
  request<Order>('orders/' + encodeURIComponent(id) + '/' + action, token, 'POST')
