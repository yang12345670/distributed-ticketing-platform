import { useCallback, useEffect, useRef, useState } from 'react'
import * as api from './api'

interface Snapshot {
  token: string
  event: api.Concert
  orders: api.Order[]
  queue?: api.Queue
}

export type Action = 'reserve' | 'pay' | 'cancel'

function explain(error: unknown) {
  return error instanceof api.ApiError ? error.message : 'Connection lost. Checking your orders and available seats…'
}

export function useTicketing() {
  const [data, setData] = useState<Snapshot>()
  const [selection, setSelection] = useState('')
  const [ticketId, setTicketId] = useState('')
  const [busy, setBusy] = useState<Action>()
  const [notice, setNotice] = useState('')
  const [connectionError, setConnectionError] = useState('')
  const [revision, setRevision] = useState(0)
  const pending = useRef<{seat: string, key: string, limited?: boolean} | undefined>(undefined)
  const nextRead = useRef(0)
  const [cooldown, setCooldown] = useState<{until: number, message: string, reserve: boolean}>()
  const active = data?.orders.find(order => order.status === 'held')
  const ticket = data?.orders.find(order => order.id === ticketId && order.status === 'paid')
  const selected = data?.event.seats.find(seat => seat.id === selection && seat.status === 'available')
  const refresh = useCallback(() => setRevision(v => v + 1), [])

  // Read polling stays active during a write cooldown to preserve admission
  // and discover a hold whose original response may have been lost.
  const cooling = cooldown?.reserve === !active
  useEffect(() => {
    if (!cooldown) return
    const timer = window.setTimeout(() => setCooldown(undefined), cooldown.until - Date.now())
    return () => clearTimeout(timer)
  }, [cooldown])

  // A payment can succeed even if the POST response was lost.
  const lastHeld = useRef<string | undefined>(undefined)
  useEffect(() => {
    const finished = data?.orders.find(o => o.id === lastHeld.current)
    if (finished?.status === 'expired') setNotice('Your hold expired. Please choose a seat again.')
    if (finished?.status === 'paid') setTicketId(finished.id)
    lastHeld.current = active?.id
  }, [data, active])

  useEffect(() => {
    if (busy) return
    let stopped = false
    let timer: number
    // Only one poll at a time. Waiting users fetch the full seat map on admission.
    let previous: Snapshot | undefined
    async function sync() {
      const remaining = nextRead.current - Date.now()
      if (remaining > 0) {
        timer = window.setTimeout(sync, remaining)
        return
      }
      let delay = 2500
      try {
        const token = previous?.token ?? await api.session()
        if (stopped) return
        const orders = previous?.queue?.admitted === false ? previous.orders : await api.orders(token)
        if (stopped) return
        const held = orders.find(order => order.status === 'held')
        const viewing = orders.find(order => order.id === ticketId && order.status === 'paid')
        const queue = held || viewing ? undefined : await api.queue(token)
        if (stopped) return
        const event = previous && !queue?.admitted ? previous.event : await api.concert()
        if (stopped) return

        if (held) pending.current = undefined
        else if (!previous && pending.current && !pending.current.limited) setNotice('Your reservation is unconfirmed. Try holding the seat again.')
        if (queue) delay = Math.max(250, queue.retryMs || 2000)
        previous = { token, orders, queue, event }
        setData(previous)
        setConnectionError('')
      } catch (error) {
        if (stopped) return
        if (error instanceof api.ApiError && error.status === 429) {
          delay = error.retryAfterMs
          nextRead.current = Date.now() + delay
        }
        if (error instanceof api.ApiError && error.status === 401) {
          api.resetSession()
          previous = undefined
          setData(undefined)
          setSelection('')
          setTicketId('')
          pending.current = undefined
        }
        setConnectionError(explain(error))
      }
      if (!stopped) timer = window.setTimeout(sync, delay)
    }
    void sync()
    const onFocus = () => refresh()
    window.addEventListener('focus', onFocus)
    return () => {
      stopped = true
      clearTimeout(timer)
      window.removeEventListener('focus', onFocus)
    }
  }, [busy, ticketId, revision, refresh])

  useEffect(() => {
    if (active || ticket) {
      setSelection('')
    } else if (selection && !selected) {
      setSelection('')
      setNotice('Someone just reserved that seat. Please choose another.')
    }
  }, [selection, selected, active, ticket])

  async function submit(action: Action) {
    if (busy || !data || connectionError || cooling) return
    if (action === 'reserve' ? !selected || !data.queue?.admitted : !active) return
    setNotice('')
    setBusy(action)
    try {
      let order: api.Order
      if (action === 'reserve') {
        if (pending.current?.seat !== selection) {
          const key = Array.from(crypto.getRandomValues(new Uint8Array(16)), n =>
            n.toString(16).padStart(2, '0')).join('')
          pending.current = {seat: selection, key}
        }
        pending.current.limited = false
        order = await api.reserve(data.token, selection, pending.current.key)
        pending.current = undefined
      } else {
        order = await api.changeOrder(data.token, active!.id, action)
      }
      setSelection('')
      setTicketId(order.status === 'paid' ? order.id : '')
      setData({
        ...data, queue: undefined,
        orders: [order, ...data.orders.filter(item => item.id !== order.id)],
      })
    } catch (error) {
      if (error instanceof api.ApiError && error.status === 429) {
        // Keep the original reservation key. Only the buyer retries a write.
        if (pending.current) pending.current.limited = true
        setCooldown({until: Date.now() + error.retryAfterMs, message: error.message, reserve: action === 'reserve'})
      } else if (error instanceof api.ApiError && error.status < 500) {
        pending.current = undefined
        setSelection('')
        setNotice(explain(error))
      } else {
        // A timeout can mean a committed mutation. Reconcile before retrying.
        setConnectionError(explain(error))
      }
    } finally {
      setBusy(undefined)
      refresh()
    }
  }

  function select(id: string) {
    if (pending.current?.seat !== id) pending.current = undefined
    setSelection(id === selection ? '' : id)
    setNotice('')
  }

  return {
    data, active, selected, select, ticket, setTicketId, submit, busy, refresh,
    error: connectionError || (cooling && cooldown?.message) || notice, offline: Boolean(connectionError), cooling,
    dismiss: () => {
      if (cooldown && cooling) setCooldown({...cooldown, message: ''})
      setNotice('')
    },
  }
}
