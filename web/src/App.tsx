import { useEffect, useRef, useState } from 'react'
import {
  AlertCircle, ArrowRight, AudioLines, CalendarDays, Check, CircleCheck,
  Clock3, LoaderCircle, MapPin, ReceiptText, Ticket, Users, X,
} from 'lucide-react'
import type { Concert, Order, Queue, Seat } from './api'
import { useTicketing } from './useTicketing'

type Booking = ReturnType<typeof useTicketing>
const seatStatus = { available: 'Available', held: 'Held', sold: 'Sold', selected: 'Selected' }
const orderStatus = { held: 'Awaiting payment', cancelled: 'Cancelled', expired: 'Expired', paid: 'Paid' }
const seatRow = (id: string) => id.replace(/\d+$/, '')
const seatNumber = (id: string) => id.slice(seatRow(id).length)
const seatLabel = (id: string) => 'Row ' + seatRow(id) + ', Seat ' + seatNumber(id)
const performanceTime = new Intl.DateTimeFormat('en-US', {
  timeZone: 'Asia/Shanghai', year: 'numeric', month: 'short', day: 'numeric',
  weekday: 'short', hour: '2-digit', minute: '2-digit', hour12: true,
})

function Poster({ event }: { event: Concert }) {
  return <section className="poster">
    <div className="eyebrow">LIVE IN CONCERT</div>
    <h1>{event.title}</h1>
    <div className="details">
      <span><CalendarDays />{performanceTime.format(new Date(event.date))}</span>
      <span><MapPin />{event.venue}</span>
    </div>
  </section>
}

function SeatMap({ seats, selection, onSelect, locked }: {
  seats: Seat[], selection: string, onSelect: (id: string) => void, locked: boolean
}) {
  const rows = new Map<string, Seat[]>()
  for (const seat of seats) {
    const row = seatRow(seat.id)
    if (!rows.has(row)) rows.set(row, [])
    rows.get(row)!.push(seat)
  }
  return <section className="card map">
    <div className="map-title">
      <h2>Choose your seat</h2>
      <div className="legend">
        {(['available', 'selected', 'held', 'sold'] as const).map(kind =>
          <span key={kind}><i className={'chair ' + kind}/>{seatStatus[kind]}</span>)}
      </div>
    </div>
    <div className="stage">
      <svg viewBox="0 0 400 40" preserveAspectRatio="none" aria-hidden>
        <defs>
          <linearGradient id="stage" x2="0" y2="1">
            <stop stopColor="#d6e4e4" /><stop offset="1" stopColor="#f6f9f9"/>
          </linearGradient>
        </defs>
        <path d="M1 16Q200 -12 399 16L374 40Q200 14 26 40Z" fill="url(#stage)" />
        <path d="M1 16Q200 -12 399 16" stroke="#a4baba" strokeWidth="2.5" fill="none" />
      </svg>
      <span>STAGE</span>
    </div>
    <div className="rows">
      {[...rows.keys()].sort().map(row => <div key={row} className="seat-row">
        <span>{row}</span>
        {rows.get(row)!.sort((a, b) => Number(seatNumber(a.id)) - Number(seatNumber(b.id))).map(seat => {
          const chosen = seat.id === selection
          const kind = chosen ? 'selected' : seat.status
          return <button key={seat.id} className={'chair ' + kind} aria-pressed={chosen}
            aria-label={seatLabel(seat.id) + ', ' + seatStatus[kind]}
            disabled={locked || seat.status !== 'available'} onClick={() => onSelect(seat.id)}>
            {chosen ? <Check strokeWidth={3} /> : seatNumber(seat.id)}
          </button>
        })}
        <span>{row}</span>
      </div>)}
    </div>
  </section>
}

function WaitingRoom({ queue }: { queue: Queue }) {
  return <section className="card centered">
    <div className="round-icon"><Users size={28}/></div>
    <h2>Waiting room</h2>
    <p>Your place in line</p>
    <strong className="position">{queue.position.toLocaleString('en-US')}</strong>
    <p>Queue size: {queue.depth.toLocaleString('en-US')}. The seat map will open automatically when it’s your turn.</p>
    <span className="sync"><LoaderCircle className="spin"/>Keep this page open to stay in line.</span>
  </section>
}

function TicketCard({ event, order }: { event: Concert, order: Order }) {
  const issuing = order.ticketReady === false
  return <section className="card centered">
    <div className="round-icon"><CircleCheck size={30}/></div>
    <h2>Payment successful</h2>
    {issuing
      ? <span className="sync" role="status"><LoaderCircle className="spin"/>Issuing your ticket. It will appear here automatically.</span>
      : <article className="ticket">
          <div className="eyebrow">Digital ticket</div>
          <h3>{event.title}</h3>
          <p>{performanceTime.format(new Date(event.date))}</p>
          <p>{event.venue}</p>
          <div className="ticket-seat"><Ticket/>{seatLabel(order.seatId)}</div>
          <div className="code">Order ID {order.id}</div>
        </article>}
  </section>
}

function Checkout({ booking }: { booking: Booking }) {
  const {data, active, selected, ticket, setTicketId, submit, busy, offline, refresh, cooling} = booking
  const [, tick] = useState(0)
  const expires = Date.parse(active?.expiresAt || '')
  const seconds = Math.max(0, Math.ceil((expires - Date.now()) / 1000))
  useEffect(() => {
    if (!expires) return
    const timer = window.setInterval(() => {
      tick(n => n + 1)
      if (Date.now() >= expires) {
        clearInterval(timer)
        refresh()
      }
    }, 500)
    return () => clearInterval(timer)
  }, [expires, refresh])

  const seatId = ticket?.seatId || active?.seatId || selected?.id
  const price = ticket?.price ?? active?.price ?? data!.event.price
  const action = ticket ? (active ? 'Back to checkout' : 'Buy another ticket') : active ? 'Simulate payment' : 'Hold seat'
  const disabled = busy || (!ticket && (offline || cooling || (active ? !seconds : !selected || !data?.queue?.admitted)))

  return <aside className="card checkout">
    <h2>{ticket ? 'Order details' : active ? 'Checkout' : 'Your selection'}</h2>
    {active && !ticket &&
      <div className="countdown"><Clock3/>
        {seconds ? <>Hold expires in <b>{Math.floor(seconds/60)}:{String(seconds%60).padStart(2,'0')}</b></>
          : 'Your hold expired. Updating your order…'}
      </div>}
    <dl>
      <div><dt>Ticket type</dt><dd>Standard</dd></div>
      <div><dt>Price</dt><dd>CNY {price}</dd></div>
      <div><dt>Seat</dt><dd>{seatId ? <span className="selected-label">{seatLabel(seatId)}</span> : <span className="muted">None selected</span>}</dd></div>
      {ticket && <div><dt>Status</dt><dd>Paid</dd></div>}
    </dl>
    <div className="total">{ticket ? 'Paid' : 'Total'} <strong><small>CNY</small>{seatId ? price : 0}</strong></div>
    <button className="primary" disabled={!!disabled}
      onClick={() => ticket ? setTicketId('') : submit(active ? 'pay' : 'reserve')}>
      {busy && busy !== 'cancel' ? <LoaderCircle className="spin" /> : cooling && !ticket ? 'Please wait…' : <>{action}<ArrowRight /></>}
    </button>
    {active && !ticket && <button className="secondary" onClick={() => submit('cancel')} disabled={!!busy || offline || cooling}>
      {busy === 'cancel' ? 'Cancelling…' : 'Cancel reservation'}
    </button>}
    <p className="hint">{ticket ? 'Find this ticket in My orders on this browser.' :
      active ? 'This is a demo. You won’t be charged.' : 'You can hold one seat at a time.'}</p>
  </aside>
}

function Orders({ booking, close }: { booking: Booking, close: () => void }) {
  const ref = useRef<HTMLDialogElement>(null)
  useEffect(() => { ref.current?.showModal() }, [])
  return <dialog ref={ref} aria-labelledby="orders" onClose={close}>
    <div className="orders-head"><h2 id="orders">My orders</h2>
      <button aria-label="Close" onClick={() => ref.current?.close()}><X/></button>
    </div>
    <p className="muted">{booking.data?.event.title}</p>
    {!booking.data?.orders.length && <p className="empty">You have no orders yet.</p>}
    {booking.data?.orders.map(order => <div key={order.id} className="order">
      <div className="order-head">
        <strong>{seatLabel(order.seatId)} | CNY {order.price}</strong>
        {order.status === 'paid' || order.status === 'held'
          ? <button disabled={!!booking.busy} onClick={() => {
              booking.setTicketId(order.status === 'paid' ? order.id : '')
              ref.current?.close()
            }}>{order.status === 'held' ? 'Pay now' : order.ticketReady === false ? 'Check ticket status' : 'View ticket'}<ArrowRight/></button>
          : <span className="muted">{orderStatus[order.status]}</span>}
      </div>
      <div className="code">Order ID {order.id}</div>
    </div>)}
  </dialog>
}

export default function App() {
  const booking = useTicketing()
  const { data, active, selected, select, ticket, busy, error, offline, refresh, dismiss } = booking
  const [showOrders, setShowOrders] = useState(false)
  return <>
    <header>
      <nav className="wrap">
        <div className="brand"><AudioLines strokeWidth={2.8}/>Soundstage</div>
        <button className="orders-button" disabled={!data || !!busy}
          onClick={() => { refresh(); setShowOrders(true) }}>
          <ReceiptText/>My orders{active && <i/>}
        </button>
      </nav>
    </header>
    <main className="wrap">
      {error && <div role="alert" className="error"><AlertCircle/>{error}
        <button onClick={offline ? refresh : dismiss}>{offline ? 'Retry' : 'Close'}</button>
      </div>}
      {data && <Poster event={data.event}/>}
      {!data ? !error && <p className="loading"><LoaderCircle className="spin"/>Connecting to Soundstage…</p>
      : <div className="layout">
          {ticket ? <TicketCard order={ticket} event={data.event}/>
            : active || data.queue?.admitted ?
              <SeatMap seats={data.event.seats} selection={active?.seatId || selected?.id || ''}
                onSelect={select} locked={!!active || !!busy || offline} />
            : data.queue ? <WaitingRoom queue={data.queue}/>
            : <section className="card centered"><LoaderCircle className="spin"/>Updating seats…</section>}
          <Checkout booking={booking}/>
        </div>}
      {showOrders && <Orders booking={booking} close={() => setShowOrders(false)} />}
    </main>
  </>
}
