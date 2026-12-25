import React, { useState, useEffect } from 'react'
import {
  ChevronLeft,
  ChevronRight,
  CalendarDays,
  Clock3,
  Search,
  Flame,
  ArrowUpRight,
  AlarmClock,
} from 'lucide-react'
type Unit = {
  source: string
  machine_id: string
  machine_name?: string
  factory_id: string
  timestamp: string
  quality: string
  values: Record<string, unknown>
}
type Job = {
  number: string
  machine: string
  product: string
  status: string
  target: string
  shift: string
  start: string
  end: string
  entries: { good: string; scrap: string; at: string }[]
}
type Props = {
  tenant: string
  token: string
  factories: { id: string; active: boolean; name: string }[]
  units: Unit[]
  fresh: (m: Unit) => boolean
  alerts: { factory_id: string }[]
  available: boolean
  stream: boolean
  online: boolean
  open: (f: string, m: string) => void
}
const zone = 'Europe/Istanbul'
const dateKey = (d: Date) => d.toLocaleDateString('sv-SE', { timeZone: zone })
const move = (key: string, n: number) =>
  new Date(Date.parse(key + 'T12:00:00Z') + n * 86400000)
const time = (s: string) =>
  new Date(s).toLocaleTimeString('tr-TR', {
    hour: '2-digit',
    minute: '2-digit',
    timeZone: zone,
  })
const fmt = (n: number) =>
  n.toLocaleString('tr-TR', { maximumFractionDigits: 2 })
const status: Record<string, string> = {
  planned: 'Planlandı',
  running: 'Üretimde',
  paused: 'Bekliyor',
  finished: 'Tamamlandı',
  cancelled: 'İptal',
}
const temp = (v: unknown) =>
  typeof v === 'number' && Number.isFinite(v) ? fmt(v) + ' °C' : '—'
export default function FactoryBoard(p: Props) {
  const factories = p.factories.filter((f) => f.active)
  const [id, select] = useState(
    () => sessionStorage.getItem('mes-factory-' + p.tenant) || '',
  )
  const factory =
    factories.find((f) => f.id === id)?.id ||
    factories.find((f) => p.units.some((x) => x.factory_id === f.id))?.id ||
    factories[0]?.id
  const [data, set] = useState<Job[]>(),
    [error, fail] = useState(false),
    [q, search] = useState(''),
    [tab, show] = useState('Fırınlar'),
    [day, pick] = useState(dateKey(new Date())),
    [planned, plan] = useState(false)
  const today = dateKey(new Date())
  useEffect(() => {
    let current = true,
      loading = false
    set(undefined)
    fail(false)
    if (!factory) return
    async function load() {
      if (loading) return
      loading = true
      try {
        const r = await fetch('/api/mes/' + p.tenant + '/' + factory, {
          headers: { Authorization: 'Bearer ' + p.token },
          cache: 'no-store',
        })
        if (!r.ok) throw Error()
        const result = await r.json()
        if (current) {
          set(result.orders)
          fail(false)
        }
      } catch {
        if (current) {
          set(undefined)
          fail(true)
        }
      } finally {
        loading = false
      }
    }
    void load()
    const timer = setInterval(() => {
      if (!document.hidden) void load()
    }, 60000)
    return () => {
      current = false
      clearInterval(timer)
    }
  }, [factory, p.token, p.tenant])
  const units = p.units.filter((x) => x.factory_id === factory)
  const jobs = (data || [])
    .filter((o) => o.status !== 'cancelled')
    .sort((a, b) => Date.parse(b.start) - Date.parse(a.start))
  const entries = jobs
    .flatMap((j) =>
      j.entries.map((e) => ({ ...e, number: j.number, product: j.product })),
    )
    .filter((e) => dateKey(new Date(e.at)) === day)
  const count = p.alerts.filter((x) => x.factory_id === factory).length
  const good = entries.reduce((v, e) => v + Number(e.good), 0),
    loss = entries.reduce((v, e) => v + Number(e.scrap), 0)
  const week = Array.from({ length: 7 }, (_, i) =>
    move(day, i - ((move(day, 0).getUTCDay() + 6) % 7)),
  )
  const todays = jobs.filter(
    (x) =>
      dateKey(new Date(x.start)) <= day &&
      dateKey(new Date(Date.parse(x.end) - 1)) >= day,
  )
  const schedule = todays
    .filter((x) => !planned || x.status === 'planned')
    .reverse()
  const label = (id: string) =>
    units.find((u) => u.machine_id === id)?.machine_name || 'Fırın'
  const rows =
    tab === 'Fırınlar'
      ? units.map((u) => [
          u.machine_name || u.machine_id,
          u.quality === 'GOOD' ? temp(u.values.temperature_actual) : '—',
          p.fresh(u)
            ? 'Güncel'
            : u.quality === 'GOOD'
              ? 'Eski veri'
              : 'Geçersiz',
          temp(u.values.temperature_target),
          time(u.timestamp),
          u.machine_id,
        ])
      : tab === 'İş emirleri'
        ? todays.map((j) => [
            j.number,
            j.product,
            status[j.status],
            label(j.machine),
            j.shift,
            j.machine,
          ])
        : entries.map((e) => [
            e.number,
            e.product,
            fmt(+e.good),
            fmt(+e.scrap),
            time(e.at),
            '',
          ])
  const filtered = rows.filter((x) =>
    x
      .slice(0, 5)
      .join(' ')
      .toLocaleLowerCase('tr')
      .includes(q.trim().toLocaleLowerCase('tr')),
  )
  const heads =
    tab === 'Fırınlar'
      ? ['Fırın', 'Sıcaklık', 'Durum', 'Hedef', 'Saat']
      : tab === 'İş emirleri'
        ? ['Emir', 'Ürün', 'Durum', 'Fırın', 'Vardiya']
        : ['Emir', 'Ürün', 'Net kg', 'Fire kg', 'Saat']
  const stamp = move(day, 0).toLocaleDateString('tr-TR', {
    day: 'numeric',
    month: 'long',
    year: 'numeric',
    timeZone: zone,
  })
  const empty = error
    ? 'Üretim verisi alınamadı.'
    : !data
      ? 'Yükleniyor…'
      : 'Bu tarihte kayıt yok.'
  if (!factory) return <p>Aktif fabrika bulunamadı.</p>
  return (
    <div className="board">
      <section className="bcard kpis">
        <div className="brow">
          <h2>Fabrika performansı</h2>
          <select
            aria-label="Fabrika seç"
            value={factory}
            onChange={(e) => {
              set(undefined)
              select(e.target.value)
              sessionStorage.setItem('mes-factory-' + p.tenant, e.target.value)
            }}
          >
            {factories.map((f) => (
              <option key={f.id} value={f.id}>
                {f.name}
              </option>
            ))}
          </select>
        </div>
        <div className="bkpis">
          {[
            [
              'Güncel fırın',
              units.filter(p.fresh).length + ' / ' + units.length,
              'Canlı ölçüm',
              '#overview',
            ],
            [
              'Net üretim',
              data ? fmt(good) : '—',
              'kg · ' + stamp.split(' ').slice(0, 2).join(' '),
              '#mes',
            ],
            [
              'Fire oranı',
              data && good + loss
                ? '%' + fmt((100 * loss) / (good + loss))
                : '—',
              data ? fmt(loss) + ' kg fire' : 'Veri bekleniyor',
              '#reports',
            ],
            [
              'Aktif alarm',
              p.available ? String(count) : '—',
              p.available ? 'Anlık durum' : 'Doğrulanamadı',
              '#events',
            ],
          ].map(([title, v, desc, href]) => (
            <a key={title} href={href}>
              <span>
                {title}
                <ArrowUpRight size={14} />
              </span>
              <strong>{v}</strong>
              <small>{desc}</small>
            </a>
          ))}
        </div>
      </section>
      <section className="bcard bquick">
        <h2>Günlük izleme</h2>
        <p>
          <Clock3 size={15} />
          {new Date().toLocaleDateString('tr-TR', {
            weekday: 'long',
            day: 'numeric',
            month: 'long',
            timeZone: zone,
          })}
          <b>{p.stream ? 'Canlı' : p.online ? 'Periyodik' : 'Çevrimdışı'}</b>
        </p>
        <div>
          <a href="#events">
            <AlarmClock size={15} />
            Alarmlar
          </a>
          <a href="#overview">
            <Flame size={15} />
            İzle
          </a>
        </div>
      </section>
      <section className="bcard btable">
        <div className="brow">
          <div className="bseg">
            {['Fırınlar', 'İş emirleri', 'Üretim'].map((t) => (
              <button
                key={t}
                aria-pressed={tab === t}
                onClick={() => {
                  show(t)
                  search('')
                }}
              >
                {t}
              </button>
            ))}
          </div>
          <label>
            <Search size={15} />
            <input
              type="search"
              aria-label="Tabloda ara"
              placeholder="Ara"
              value={q}
              onChange={(e) => search(e.target.value)}
            />
          </label>
        </div>
        <div className="bcaption">
          {tab === 'Fırınlar' ? 'Son ölçümler · Türkiye saati' : stamp}
          <a href={tab === 'Fırınlar' ? '#overview' : '#mes'}>Tümünü gör ↗</a>
        </div>
        <table>
          <thead>
            <tr>
              {heads.map((h) => (
                <th key={h}>{h}</th>
              ))}
            </tr>
          </thead>
          <tbody>
            {filtered.map((row, i) => (
              <tr key={row[0] + i}>
                {row.slice(0, 5).map((v, j) => (
                  <td
                    key={j}
                    data-head={heads[j]}
                    data-status={j === 2 ? v : ''}
                  >
                    {!j && tab === 'Fırınlar' ? (
                      <button onClick={() => p.open(factory, row[5])}>
                        {v}
                      </button>
                    ) : (
                      v
                    )}
                  </td>
                ))}
              </tr>
            ))}
          </tbody>
        </table>
        {!filtered.length && (
          <p>
            {q
              ? 'Eşleşen kayıt yok.'
              : tab === 'Fırınlar'
                ? 'Ölçüm yok.'
                : empty}
          </p>
        )}
        <div className="bcaption">
          {filtered.length} kayıt <a href="#mes">Üretim yönetimi ↗</a>
        </div>
        {tab === 'Fırınlar' &&
          !q &&
          jobs.some((j) => j.status === 'running') && (
            <div className="bprogress">
              <h2>Devam eden üretim</h2>
              {jobs
                .filter((j) => j.status === 'running')
                .map((j) => {
                  const done = j.entries.reduce(
                    (sum, e) => sum + Number(e.good),
                    0,
                  )
                  return (
                    <a href="#mes" key={j.number}>
                      <span>
                        {label(j.machine)} · {j.product}
                      </span>
                      <b>
                        {fmt(done)} / {fmt(+j.target)} kg
                      </b>
                      <progress
                        aria-label={j.number}
                        value={done}
                        max={+j.target}
                      />
                    </a>
                  )
                })}
            </div>
          )}
      </section>
      <section className="bcard bcalendar">
        <div className="brow">
          <h2>Üretim takvimi</h2>
          <button onClick={() => pick(today)}>Bugün</button>
        </div>
        <div className="bmonth">
          <span>{stamp}</span>
          {[-7, 7].map((n) => (
            <button
              key={n}
              aria-label={n < 0 ? 'Önceki hafta' : 'Sonraki hafta'}
              onClick={() => pick(dateKey(move(day, n)))}
            >
              {n < 0 ? <ChevronLeft size={16} /> : <ChevronRight size={16} />}
            </button>
          ))}
        </div>
        <div className="bweek">
          {week.map((d) => (
            <button
              key={dateKey(d)}
              onClick={() => pick(dateKey(d))}
              aria-pressed={dateKey(d) === day}
            >
              <b>{d.getUTCDate()}</b>
              {d.toLocaleDateString('tr-TR', {
                weekday: 'short',
                timeZone: zone,
              })}
            </button>
          ))}
        </div>
        <div className="bsub">
          {['Tüm işler', 'Planlanan'].map((s, i) => (
            <button
              key={s}
              aria-pressed={planned === !!i}
              onClick={() => plan(!!i)}
            >
              {s}
            </button>
          ))}
        </div>
        <div className="bagenda">
          {schedule.map((j) => (
            <a key={j.number} href="#mes">
              <span>
                <CalendarDays size={15} />
                {j.number} · {j.shift}
              </span>
              <small>
                {time(j.start)} – {time(j.end)}
              </small>
              <strong>{j.product}</strong>
              <small>
                {label(j.machine)} · {status[j.status]}
              </small>
            </a>
          ))}
          {!schedule.length && <p>{empty}</p>}
        </div>
      </section>
    </div>
  )
}
