import Finance from './Finance'
import Operations from './Operations'
import Purchasing from './Purchasing'
import Stock, { PickMaterial } from './Stock'
import React, { useState, useEffect, useRef } from 'react'
import {
  Plus,
  ClipboardList,
  CalendarDays,
  Flame,
  Layers,
  Users,
  RefreshCw,
  X,
} from 'lucide-react'
import './mes.css'

type Unit = {
  machine_id: string
  machine_name?: string
  factory_id: string
  quality: string
  timestamp: string
  values: Record<string, unknown>
}
type Facility = { id: string; name: string; active: boolean }
type Entry = {
  at: string
  shift: string
  material: string
  lot: string
  input: string
  good: string
  scrap: string
  reason: string
}
type Order = {
  number: string
  revision: number
  status: string
  product: string
  alloy: string
  machine: string
  shift: string
  target: string
  start: string
  end: string
  entries: Entry[]
  history: { at: string; action: string }[]
}
type Props = {
  stock?: boolean
  module?: string
  purchasing?: boolean
  token: string
  tenant: string
  units: Unit[]
  factories: Facility[]
}
const state: Record<string, string> = {
  planned: 'Planlandı',
  running: 'Üretimde',
  paused: 'Duraklatıldı',
  finished: 'Tamamlandı',
  cancelled: 'İptal',
}
const verb: Record<string, string> = {
  plan: 'Planla',
  start: 'Başlat',
  pause: 'Duraklat',
  resume: 'Devam et',
  entry: 'Üretim kaydı',
  finish: 'Tamamla',
  cancel: 'İptal et',
}
const modes = [
  ['orders', 'İş emirleri', ClipboardList],
  ['plan', 'Plan', CalendarDays],
  ['heat', 'Fırınlar', Flame],
  ['shift', 'Vardiyalar', Users],
  ['stock', 'Malzeme ve fire', Layers],
] as const
const fmt = (n: number) =>
  n.toLocaleString('tr-TR', { maximumFractionDigits: 3 })
const when = (s: string) =>
  new Date(s).toLocaleString('tr-TR', {
    timeZone: 'Europe/Istanbul',
    day: '2-digit',
    month: '2-digit',
    year: 'numeric',
    hour: '2-digit',
    minute: '2-digit',
  })
const local = (s: number | string) =>
  new Date(new Date(s).valueOf() + 10800000).toISOString().slice(0, 16)
const sum = (rows: Entry[], k: 'input' | 'good' | 'scrap') =>
  rows.reduce((v, r) => v + Math.round(Number(r[k]) * 1000), 0) / 1000
const totals = (rows: Entry[]) => {
  const input = sum(rows, 'input'),
    good = sum(rows, 'good'),
    scrap = sum(rows, 'scrap')
  return (
    <div className="mes-nums">
      {[
        ['Hammadde', fmt(input) + ' kg'],
        ['Net üretim', fmt(good) + ' kg'],
        ['Fire', fmt(scrap) + ' kg'],
        ['Fire oranı', input ? '%' + fmt((scrap * 100) / input) : '—'],
      ].map(([k, v]) => (
        <div key={k}>
          <span>{k}</span>
          <b>{v}</b>
        </div>
      ))}
    </div>
  )
}
export default function Mes(p: Props) {
  const [selected, select] = useState(
    () => sessionStorage.getItem('mes-factory-' + p.tenant) || '',
  )
  const choices = p.factories.filter((f) => f.active)
  const factory = choices.find((f) => f.id === selected)?.id || choices[0]?.id
  if (!factory) return <p>Aktif fabrika erişiminiz bulunmuyor.</p>
  return (
    <div className="mes">
      <label className="mes-factory">
        Fabrika
        <select
          value={factory}
          onChange={(e) => {
            select(e.target.value)
            sessionStorage.setItem('mes-factory-' + p.tenant, e.target.value)
          }}
        >
          {choices.map((f) => (
            <option key={f.id} value={f.id}>
              {f.name}
            </option>
          ))}
        </select>
      </label>
      {p.module === 'finance' ? (
        <Finance
          key={factory}
          tenant={p.tenant}
          factory={factory}
          token={p.token}
        />
      ) : p.module ? (
        <Operations
          key={factory + '-' + p.module}
          page={p.module}
          token={p.token}
          factory={factory}
          tenant={p.tenant}
        />
      ) : p.purchasing ? (
        <Purchasing
          key={factory}
          tenant={p.tenant}
          factory={factory}
          token={p.token}
        />
      ) : p.stock ? (
        <Stock
          key={factory}
          factory={factory}
          tenant={p.tenant}
          token={p.token}
        />
      ) : (
        <Workspace
          key={factory}
          {...p}
          factory={factory}
          units={p.units
            .filter((m) => m.factory_id === factory)
            .sort((a, b) =>
              (a.machine_name || a.machine_id).localeCompare(
                b.machine_name || b.machine_id,
                'tr',
                { numeric: true },
              ),
            )}
        />
      )}
    </div>
  )
}
function Workspace({
  tenant,
  factory,
  units,
  token,
}: Props & { factory: string }) {
  const [mode, show] = useState('orders'),
    [list, setList] = useState<Order[]>([]),
    [write, allow] = useState(false)
  const [machine, select] = useState(''),
    [date, day] = useState(''),
    [filter, search] = useState('')
  const [loading, load] = useState(true),
    [busy, wait] = useState(false),
    [error, fail] = useState(''),
    [notice, note] = useState('')
  const [form, open] = useState<{ action: string; order?: Order; id: string }>()
  const [refresh, reload] = useState(0)
  const url = '/api/mes/' + tenant + '/' + factory
  const headers = { Authorization: 'Bearer ' + token }
  const dialog = useRef<HTMLDialogElement>(null)
  useEffect(() => {
    let active = true
    async function read() {
      try {
        const r = await fetch(url, { headers, cache: 'no-store' })
        if (!r.ok) throw Error()
        const result = await r.json()
        if (active) {
          allow(result.write)
          setList(
            result.orders.sort(
              (a: Order, b: Order) => Date.parse(a.start) - Date.parse(b.start),
            ),
          )
          fail('')
        }
      } catch {
        if (active) {
          allow(false)
          setList([])
          fail('Üretim kayıtları alınamadı. Yenileyin.')
        }
      } finally {
        if (active) load(false)
      }
    }
    void read()
    const timer = setInterval(() => {
      if (!document.hidden) void read()
    }, 30000)
    return () => {
      active = false
      clearInterval(timer)
    }
  }, [url, token, refresh])
  useEffect(() => {
    if (form) dialog.current?.showModal()
  }, [form])
  const name = (id: string) =>
    units.find((m) => m.machine_id === id)?.machine_name ||
    'Fırın · ' + id.slice(0, 6)
  const scope = list.filter((o) => !machine || o.machine === machine)
  const plans = scope.filter(
    (o) =>
      (!date ||
        (local(o.start).slice(0, 10) <= date &&
          local(Date.parse(o.end) - 1).slice(0, 10) >= date)) &&
      (!filter || o.status === filter),
  )
  const entries = scope
    .flatMap((o) =>
      o.entries.map((e) => ({ ...e, number: o.number, machine: o.machine })),
    )
    .filter((e) => !date || local(e.at).startsWith(date))
    .sort((a, b) => Date.parse(b.at) - Date.parse(a.at))
  function edit(action: string, order?: Order) {
    note('')
    open({ action, order, id: crypto.randomUUID() })
  }
  const [problem, setProblem] = useState('')
  function close() {
    open(undefined)
    setProblem('')
  }
  async function save(e: React.FormEvent<HTMLFormElement>) {
    e.preventDefault()
    if (!form || busy) return
    const { order, action, id } = form
    const vals = Object.fromEntries(new FormData(e.currentTarget)) as Record<
      string,
      string
    >
    const number = order?.number || vals.number
    delete vals.number
    if (action === 'plan') {
      vals.start += '+03:00'
      vals.end += '+03:00'
    }
    wait(true)
    setProblem('')
    try {
      const r = await fetch(url, {
        method: 'POST',
        headers: { ...headers, 'Content-Type': 'application/json' },
        body: JSON.stringify({
          number,
          revision: order?.revision || 0,
          action,
          request_id: id,
          ...(['plan', 'entry'].includes(action) ? { [action]: vals } : {}),
        }),
      })
      if (!r.ok) {
        const msg = await r.json().catch(() => ({}))
        setProblem(
          typeof msg.detail === 'string'
            ? msg.detail
            : 'Alanları kontrol edin. Miktarlar en fazla üç ondalık basamak olabilir.',
        )
        return
      }
      close()
      note(number.toUpperCase() + ' · Kaydedildi.')
      reload((v) => v + 1)
      search('')
      day('')
      select('')
      show('orders')
    } catch {
      setProblem('Sunucudan onay gelmedi. Aynı formu tekrar gönderebilirsiniz.')
    } finally {
      wait(false)
    }
  }
  function card(o: Order) {
    const actual = sum(o.entries, 'good')
    const controls =
      o.status === 'planned'
        ? ['start', 'plan', 'cancel']
        : o.status === 'running'
          ? ['entry', 'pause', 'finish']
          : o.status === 'paused'
            ? ['resume', 'finish']
            : []
    return (
      <article className="mg-box mes-order" key={o.number}>
        <div className="mes-row">
          <strong>{o.number}</strong>
          <span className={'mes-badge ' + o.status}>{state[o.status]}</span>
        </div>
        <h3>
          {o.product} {o.alloy && ' · ' + o.alloy}
        </h3>
        <p>
          {name(o.machine)} · {o.shift}
        </p>
        <p>
          {when(o.start)} – {when(o.end)}
        </p>
        <div className="mes-row">
          <b>
            {fmt(actual)} / {fmt(+o.target)} kg
          </b>
          <span>%{fmt((actual * 100) / +o.target)}</span>
        </div>
        <progress value={actual} max={+o.target} />
        {write && controls.length > 0 && (
          <div className="mes-actions">
            {controls.map((a, i) => (
              <button
                key={a}
                onClick={() => edit(a, o)}
                className={i === 0 ? 'mes-go' : ''}
              >
                {a === 'plan' ? 'Düzenle' : verb[a]}
              </button>
            ))}
          </div>
        )}
        <details>
          <summary>Üretim ve işlem geçmişi ({o.entries.length})</summary>
          {totals(o.entries)}
          {o.entries.map((e, i) => (
            <p key={i}>
              {when(e.at)} · {e.shift} · {e.material} / {e.lot} · {fmt(+e.good)}{' '}
              kg ürün · {fmt(+e.scrap)} kg fire {e.reason}
            </p>
          ))}
          {o.history.map((h, i) => (
            <p key={i}>
              {when(h.at)} · {verb[h.action]}
            </p>
          ))}
        </details>
      </article>
    )
  }
  const order = form?.order,
    action = form?.action
  const initial = Math.ceil(Date.now() / 900000) * 900000
  const field = (
    label: string,
    key: string,
    value = '',
    kind = 'text',
    required = true,
  ) => (
    <label>
      {label}
      <input
        name={key}
        type={kind}
        defaultValue={value}
        required={required}
        {...(kind === 'number'
          ? {
              inputMode: 'decimal',
              step: '0.001',
              min: ['target', 'input'].includes(key) ? '0.001' : '0',
              max: '999999999.999',
            }
          : key === 'number'
            ? {
                maxLength: 40,
                pattern: '[A-Za-z0-9][A-Za-z0-9_.\\/\\-]{0,39}',
                placeholder: 'Örn. IE-001',
              }
            : { maxLength: key === 'shift' ? 40 : 60 })}
      />
    </label>
  )
  return (
    <>
      <div className="mes-row mes-toolbar">
        <span>
          {loading
            ? 'Yükleniyor…'
            : write
              ? 'Üretim kaydı açık'
              : 'Salt okunur'}{' '}
          · Türkiye saati
        </span>
        <button
          title="Üretimi yenile"
          aria-label="Üretimi yenile"
          onClick={() => reload((v) => v + 1)}
        >
          <RefreshCw size={16} />
        </button>
        {write && (
          <button
            className="mes-go"
            disabled={!units.length}
            onClick={() => edit('plan')}
          >
            <Plus size={17} />
            İş emri
          </button>
        )}
      </div>
      {!units.length && <p>Bu fabrikada görüntülenebilir fırın yok.</p>}
      <div className="mes-tabs">
        {modes.map(([k, t, I]) => (
          <button
            key={k}
            aria-pressed={mode === k}
            onClick={() => {
              show(k)
              search('')
            }}
          >
            <I size={16} />
            {t}
          </button>
        ))}
      </div>
      <div className="mes-filters">
        <label>
          Fırın
          <select value={machine} onChange={(e) => select(e.target.value)}>
            <option value="">Tüm fırınlar</option>
            {units.map((m) => (
              <option key={m.machine_id} value={m.machine_id}>
                {name(m.machine_id)}
              </option>
            ))}
          </select>
        </label>
        <label>
          {['stock', 'shift'].includes(mode) ? 'Kayıt günü' : 'Plan günü'}
          <input
            type="date"
            value={date}
            onChange={(e) => day(e.target.value)}
          />
        </label>
        {mode === 'orders' && (
          <label>
            Durum
            <select value={filter} onChange={(e) => search(e.target.value)}>
              <option value="">Tüm durumlar</option>
              {Object.entries(state).map(([k, v]) => (
                <option key={k} value={k}>
                  {v}
                </option>
              ))}
            </select>
          </label>
        )}
        {(date || filter || machine) && (
          <button
            onClick={() => {
              day('')
              search('')
              select('')
            }}
          >
            Temizle
          </button>
        )}
      </div>
      {notice && (
        <p role="status" className="mes-ok">
          {notice}
        </p>
      )}
      {error ? (
        <p role="alert">{error}</p>
      ) : loading ? null : mode === 'orders' ? (
        <div className="mes-grid">{plans.map(card)}</div>
      ) : mode === 'plan' ? (
        <>
          <h2>Üretim takvimi</h2>
          {plans.map((o) => (
            <div className="mg-box mes-line" key={o.number}>
              <b>
                {when(o.start)} – {when(o.end)}
              </b>
              <strong>
                {name(o.machine)} · {o.shift}
              </strong>
              <span>
                {o.number} · {o.product} · {fmt(+o.target)} kg
              </span>
              <span>{state[o.status]}</span>
              {write && o.status === 'planned' && (
                <button onClick={() => edit('plan', o)}>Yeniden planla</button>
              )}
            </div>
          ))}
        </>
      ) : mode === 'heat' ? (
        <>
          {units
            .filter((m) => !machine || machine === m.machine_id)
            .map((m) => {
              const age = Date.now() - Date.parse(m.timestamp)
              const rows = plans.filter((o) => o.machine === m.machine_id)
              return (
                <section className="mg-box mes-heat" key={m.machine_id}>
                  <div className="mes-row">
                    <h2>{name(m.machine_id)}</h2>
                    <strong>
                      {m.quality === 'GOOD' &&
                      age >= -5000 &&
                      age < 15000 &&
                      typeof m.values.temperature_actual === 'number'
                        ? fmt(m.values.temperature_actual) + ' °C'
                        : 'Güncel veri yok'}
                    </strong>
                  </div>
                  {rows.length ? (
                    <>
                      {totals(rows.flatMap((r) => r.entries))}
                      <div className="mes-grid">{rows.map(card)}</div>
                    </>
                  ) : (
                    <p>Seçilen planda iş emri yok.</p>
                  )}
                </section>
              )
            })}
        </>
      ) : (
        <>
          {mode === 'shift' && (
            <>
              <h2>Vardiya planı</h2>
              {Array.from(
                new Set(
                  plans
                    .filter((o) => o.status !== 'cancelled')
                    .map((o) => o.shift),
                ),
              ).map((shift) => {
                const group = plans.filter(
                  (o) => o.shift === shift && o.status !== 'cancelled',
                )
                return (
                  <details className="mg-box mes-report" key={shift} open>
                    <summary>
                      {shift} · {group.length} iş emri · Hedef{' '}
                      {fmt(group.reduce((n, o) => n + Number(o.target), 0))} kg
                    </summary>
                    {group.map((o) => (
                      <p key={o.number}>
                        {when(o.start)} – {when(o.end)} · {name(o.machine)} ·{' '}
                        {o.number} · {state[o.status]}
                      </p>
                    ))}
                  </details>
                )
              })}
              <p>
                Plan, seçilen günle kesişen iş emirlerini gösterir. Gerçekleşen
                miktarlar kayıt saatine ve bildirilen vardiyaya göre hesaplanır.
              </p>
            </>
          )}
          {totals(entries)}
          <h2>
            {mode === 'shift' ? 'Vardiya özeti' : 'Hammadde ve fire dökümü'}
          </h2>
          {Array.from(
            new Set(
              entries.map((e) => (mode === 'shift' ? e.shift : e.material)),
            ),
          ).map((k) => {
            const rows = entries.filter(
              (e) => (mode === 'shift' ? e.shift : e.material) === k,
            )
            return (
              <details open className="mg-box mes-report" key={k}>
                <summary>
                  {k} · {rows.length} kayıt
                </summary>
                {totals(rows)}
                {rows.map((e, i) => (
                  <div className="mes-line" key={i}>
                    <b>
                      {e.number} · {name(e.machine)}
                    </b>
                    <span>
                      {when(e.at)} · {e.shift}
                    </span>
                    <span>
                      {e.material} · Lot {e.lot} · {fmt(+e.input)} kg
                    </span>
                    <span>
                      Ürün {fmt(+e.good)} kg · Fire {fmt(+e.scrap)} kg{' '}
                      {e.reason && ' · ' + e.reason}
                    </span>
                  </div>
                ))}
              </details>
            )
          })}
          {!entries.length && <p>Bu kapsamda üretim miktarı girilmemiş.</p>}
        </>
      )}
      {!loading &&
        !error &&
        !plans.length &&
        ['orders', 'plan'].includes(mode) && (
          <div className="mg-box mes-empty">
            <ClipboardList size={35} />
            <h2>İş emri bulunamadı</h2>
            <p>
              {write
                ? 'Yeni bir iş emri oluşturabilir veya filtreleri değiştirebilirsiniz.'
                : 'Planlama yetkisi olan bir kullanıcı iş emri oluşturduğunda burada görünür.'}
            </p>
          </div>
        )}
      {form && (
        <dialog
          ref={dialog}
          aria-labelledby="mes-title"
          onCancel={(e) => {
            e.preventDefault()
            if (!busy) close()
          }}
        >
          <form onSubmit={save}>
            <div className="mes-row">
              <h2 id="mes-title">
                {action === 'plan'
                  ? order
                    ? 'Yeniden planla'
                    : 'Yeni iş emri'
                  : verb[form.action]}
              </h2>
              <button
                type="button"
                onClick={close}
                disabled={busy}
                aria-label="Kapat"
              >
                <X size={20} />
              </button>
            </div>
            {order && (
              <p>
                {order.number} · {order.product} · {name(order.machine)}
              </p>
            )}
            {action === 'plan' ? (
              <>
                {!order && field('İş emri numarası', 'number')}
                {field('Ürün', 'product', order?.product)}
                <div className="mes-pair">
                  {field(
                    'Alaşım (isteğe bağlı)',
                    'alloy',
                    order?.alloy,
                    'text',
                    false,
                  )}
                  {field('Hedef ürün (kg)', 'target', order?.target, 'number')}
                </div>
                <label>
                  Fırın
                  <select
                    name="machine"
                    required
                    defaultValue={
                      order?.machine || machine || units[0]?.machine_id
                    }
                  >
                    {units.map((m) => (
                      <option key={m.machine_id} value={m.machine_id}>
                        {name(m.machine_id)}
                      </option>
                    ))}
                  </select>
                </label>
                {field('Vardiya adı', 'shift', order?.shift || 'A')}
                {field(
                  'Başlangıç (Türkiye)',
                  'start',
                  local(order?.start || initial),
                  'datetime-local',
                )}
                {field(
                  'Bitiş (Türkiye)',
                  'end',
                  local(order?.end || initial + 3600000),
                  'datetime-local',
                )}
              </>
            ) : action === 'entry' ? (
              <>
                {field('Gerçekleşen vardiya', 'shift', order?.shift)}
                <PickMaterial tenant={tenant} factory={factory} token={token} />
                {field('Tüketilen hammadde (kg)', 'input', '', 'number')}
                <div className="mes-pair">
                  {field('Net ürün (kg)', 'good', '', 'number')}
                  {field('Fire (kg)', 'scrap', '0', 'number')}
                </div>
                {field(
                  'Fire nedeni (fire varsa zorunlu)',
                  'reason',
                  '',
                  'text',
                  false,
                )}
                <p>
                  Kaydettiğinizde stok hareketleri otomatik işlenir. Net ürün ve
                  fire toplamı hammadde miktarına eşit olmalı.
                </p>
              </>
            ) : (
              <p>
                İş emri durumunu değiştirmek istediğinizden emin misiniz? Bu
                işlem fırına komut göndermez.
              </p>
            )}
            {problem && <p role="alert">{problem}</p>}
            <button className="mes-go" disabled={busy}>
              {busy
                ? 'Kaydediliyor…'
                : action === 'plan'
                  ? 'Planı kaydet'
                  : action === 'entry'
                    ? 'Partiyi kaydet'
                    : verb[form.action]}
            </button>
          </form>
        </dialog>
      )}
    </>
  )
}
