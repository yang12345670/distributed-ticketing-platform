import { useEffect, useRef, useState } from 'react'
import {
  AlertCircle, ArrowRight, AudioLines, CalendarDays, Check, CircleCheck,
  Clock3, LoaderCircle, MapPin, ReceiptText, Ticket, Users, X,
} from 'lucide-react'
import type { Concert, Order, Queue, Seat } from './api'
import { useTicketing } from './useTicketing'

type Booking = ReturnType<typeof useTicketing>
const seatStatus = { available: '可选', held: '已锁定', sold: '已售', selected: '已选' }
const orderStatus = { held: '待支付', cancelled: '已取消', expired: '已过期', paid: '已支付' }
const seatLabel = (id: string) => id.slice(0, 1) + ' 排 ' + id.slice(1) + ' 座'
const performanceTime = new Intl.DateTimeFormat('zh-CN', {
  timeZone: 'Asia/Shanghai', year: 'numeric', month: 'long', day: 'numeric',
  weekday: 'short', hour: '2-digit', minute: '2-digit', hourCycle: 'h23',
})

function Poster({ event }: { event: Concert }) {
  return <section className="poster">
    <div className="eyebrow">TIDAL ECHOES</div>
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
    const row = seat.id[0]
    if (!rows.has(row)) rows.set(row, [])
    rows.get(row)!.push(seat)
  }
  return <section className="card map">
    <div className="map-title">
      <h2>选择座位</h2>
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
      <span>舞台</span>
    </div>
    <div className="rows">
      {[...rows.keys()].sort().map(row => <div key={row} className="seat-row">
        <span>{row}</span>
        {rows.get(row)!.sort((a, b) => Number(a.id.slice(1)) - Number(b.id.slice(1))).map(seat => {
          const chosen = seat.id === selection
          const kind = chosen ? 'selected' : seat.status
          return <button key={seat.id} className={'chair ' + kind} aria-pressed={chosen}
            aria-label={seatLabel(seat.id) + '，' + seatStatus[kind]}
            disabled={locked || seat.status !== 'available'} onClick={() => onSelect(seat.id)}>
            {chosen ? <Check strokeWidth={3} /> : seat.id.slice(1)}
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
    <h2>正在排队入场</h2>
    <p>当前排位</p>
    <strong className="position">{queue.position.toLocaleString()}</strong>
    <p>队列共有 {queue.depth.toLocaleString()} 人，轮到你时将自动进入选座页。</p>
    <span className="sync"><LoaderCircle className="spin"/>正在自动更新，请保持页面打开</span>
  </section>
}

function TicketCard({ event, order }: { event: Concert, order: Order }) {
  const issuing = order.ticketReady === false
  return <section className="card centered">
    <div className="round-icon"><CircleCheck size={30}/></div>
    <h2>支付成功</h2>
    {issuing
      ? <span className="sync" role="status"><LoaderCircle className="spin"/>出票中，电子票将自动显示</span>
      : <article className="ticket">
          <div className="eyebrow">电子票</div>
          <h3>{event.title}</h3>
          <p>{performanceTime.format(new Date(event.date))}</p>
          <p>{event.venue}</p>
          <div className="ticket-seat"><Ticket/>{seatLabel(order.seatId)}</div>
          <div className="code">订单号 {order.id}</div>
        </article>}
  </section>
}

function Checkout({ booking }: { booking: Booking }) {
  const {data, active, selected, ticket, setTicketId, submit, busy, offline, refresh} = booking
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
  const action = ticket ? (active ? '返回待支付订单' : '继续购票') : active ? '模拟支付 ¥' + price : '确认锁座'
  const disabled = busy || (!ticket && (offline || (active ? !seconds : !selected || !data?.queue?.admitted)))

  return <aside className="card checkout">
    <h2>{ticket ? '订单详情' : active ? '确认支付' : '购票信息'}</h2>
    {active && !ticket &&
      <div className="countdown"><Clock3/>
        {seconds ? <>锁座剩余时间 <b>{Math.floor(seconds/60)}:{String(seconds%60).padStart(2,'0')}</b></>
          : '锁座已超时，正在更新订单'}
      </div>}
    <dl>
      <div><dt>票档</dt><dd>全场统一价</dd></div>
      <div><dt>单价</dt><dd>¥{price}</dd></div>
      <div><dt>座位</dt><dd>{seatId ? <span className="selected-label">{seatLabel(seatId)}</span> : <span className="muted">尚未选择</span>}</dd></div>
      {ticket && <div><dt>订单状态</dt><dd>已支付</dd></div>}
    </dl>
    <div className="total">{ticket ? '已支付' : '合计'} <strong><small>¥</small>{seatId ? price : 0}</strong></div>
    <button className="primary" disabled={!!disabled}
      onClick={() => ticket ? setTicketId('') : submit(active ? 'pay' : 'reserve')}>
      {busy && busy !== 'cancel' ? <LoaderCircle className="spin" /> : <>{action}<ArrowRight /></>}
    </button>
    {active && !ticket && <button className="secondary" onClick={() => submit('cancel')} disabled={!!busy || offline}>
      {busy === 'cancel' ? '正在取消…' : '取消预订'}
    </button>}
    <p className="hint">{ticket ? '可在本浏览器的「我的订单」中查看' :
      active ? '此为模拟支付，不会产生实际扣款' : '每次可选 1 个座位，锁座后请及时支付'}</p>
  </aside>
}

function Orders({ booking, close }: { booking: Booking, close: () => void }) {
  const ref = useRef<HTMLDialogElement>(null)
  useEffect(() => { ref.current?.showModal() }, [])
  return <dialog ref={ref} aria-labelledby="orders" onClose={close}>
    <div className="orders-head"><h2 id="orders">我的订单</h2>
      <button aria-label="关闭" onClick={() => ref.current?.close()}><X/></button>
    </div>
    <p className="muted">{booking.data?.event.title}</p>
    {!booking.data?.orders.length && <p className="empty">暂无订单</p>}
    {booking.data?.orders.map(order => <div key={order.id} className="order">
      <div className="order-head">
        <strong>{seatLabel(order.seatId)} · ¥{order.price}</strong>
        {order.status === 'paid' || order.status === 'held'
          ? <button disabled={!!booking.busy} onClick={() => {
              booking.setTicketId(order.status === 'paid' ? order.id : '')
              ref.current?.close()
            }}>{order.status === 'held' ? '去支付' : order.ticketReady === false ? '查看出票进度' : '查看电子票'}<ArrowRight/></button>
          : <span className="muted">{orderStatus[order.status]}</span>}
      </div>
      <div className="code">订单号 {order.id}</div>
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
        <div className="brand"><AudioLines strokeWidth={2.8}/>声场票务</div>
        <button className="orders-button" disabled={!data || !!busy}
          onClick={() => { refresh(); setShowOrders(true) }}>
          <ReceiptText/>我的订单{active && <i/>}
        </button>
      </nav>
    </header>
    <main className="wrap">
      {error && <div role="alert" className="error"><AlertCircle/>{error}
        <button onClick={offline ? refresh : dismiss}>{offline ? '重试' : '关闭'}</button>
      </div>}
      {data && <Poster event={data.event}/>}
      {!data ? !error && <p className="loading"><LoaderCircle className="spin"/>正在连接售票系统…</p>
      : <div className="layout">
          {ticket ? <TicketCard order={ticket} event={data.event}/>
            : active || data.queue?.admitted ?
              <SeatMap seats={data.event.seats} selection={active?.seatId || selected?.id || ''}
                onSelect={select} locked={!!active || !!busy || offline} />
            : data.queue ? <WaitingRoom queue={data.queue}/>
            : <section className="card centered"><LoaderCircle className="spin"/>正在同步座位…</section>}
          <Checkout booking={booking}/>
        </div>}
      {showOrders && <Orders booking={booking} close={() => setShowOrders(false)} />}
    </main>
  </>
}
