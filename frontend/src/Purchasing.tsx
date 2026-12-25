import React, { useEffect, useState, useRef } from 'react'
import {
  ShoppingCart,
  Truck,
  Building2,
  ChartNoAxesCombined,
  Plus,
  RefreshCw,
  X,
} from 'lucide-react'
import './purchasing.css'
type Vendor = {
  code: string
  name: string
  contact: string
  email: string
  phone: string
  revision: number
  active: boolean
}
type Order = {
  supplier: string
  supplier_name: string
  number: string
  material: string
  kg: string
  price: string
  ordered: string
  due: string
  remaining: string
  delivered: string
  total: string
  revision: number
  status: string
  reason?: string
  note?: string
}
type Receipt = {
  supplier: string
  supplier_name: string
  number: string
  material: string
  kg: string
  price: string
  amount: string
  quoted: string
  received: string
  document: string
  lot: string
  depot: string
}
type Data = {
  write: boolean
  orders: Order[]
  suppliers: Vendor[]
  receipts: Receipt[]
  depots: string[]
}
type Form = { id: string; action: string; order?: Order; vendor?: Vendor }
const names: Record<string, string> = {
  supplier: 'Yeni tedarikçi',
  order: 'Yeni sipariş',
  delivery: 'Teslim al',
  close: 'Kalanı kapat',
}
const states: Record<string, string> = {
  open: 'Bekliyor',
  partial: 'Kısmi teslim',
  done: 'Teslim edildi',
  closed: 'Kapatıldı',
}
const tabs = [
  ['orders', 'Siparişler', ShoppingCart],
  ['suppliers', 'Tedarikçiler', Building2],
  ['receipts', 'Teslimatlar', Truck],
  ['prices', 'Fiyatlar', ChartNoAxesCombined],
] as const
const today = () => new Date(Date.now() + 10800000).toISOString().slice(0, 10)
const date = (s: string) => s.split('-').reverse().join('.')
const kg = (n: string | number) =>
  Number(n).toLocaleString('tr-TR', { maximumFractionDigits: 3 }) + ' kg'
const tl = (n: string | number, unit = false) =>
  Number(n).toLocaleString('tr-TR', {
    style: 'currency',
    currency: 'TRY',
    maximumFractionDigits: unit ? 4 : 2,
  }) + (unit ? '/kg' : '')
const total = (rs: Receipt[], key: 'kg' | 'amount') =>
  rs.reduce((n, r) => n + Number(r[key]), 0)
const lower = (s: string) => s.trim().toLocaleLowerCase('tr')
const active = (o: Order) => ['partial', 'open'].includes(o.status)
export default function Purchasing({
  tenant,
  factory,
  token,
}: {
  tenant: string
  factory: string
  token: string
}) {
  const [data, set] = useState<Data>(),
    [error, fail] = useState(false),
    [version, reload] = useState(0)
  const [tab, show] = useState('orders'),
    [form, open] = useState<Form>()
  const [q, search] = useState(''),
    [supplier, filter] = useState(''),
    [status, state] = useState(''),
    [from, start] = useState(''),
    [until, end] = useState('')
  const [busy, wait] = useState(false),
    [problem, report] = useState(''),
    [notice, note] = useState('')
  const dialog = useRef<HTMLDialogElement>(null)
  const url = '/api/purchases/' + tenant + '/' + factory
  useEffect(() => {
    let current = true
    async function read() {
      try {
        const r = await fetch(url, {
          headers: { Authorization: 'Bearer ' + token },
          cache: 'no-store',
        })
        if (!r.ok) throw Error()
        const result = await r.json()
        if (current) {
          set(result)
          fail(false)
          if (!result.write) open(undefined)
        }
      } catch {
        if (current) {
          set(undefined)
          fail(true)
        }
      }
    }
    void read()
    const timer = setInterval(() => {
      if (!document.hidden && !dialog.current) void read()
    }, 30000)
    return () => {
      current = false
      clearInterval(timer)
    }
  }, [url, token, version])
  useEffect(() => {
    if (form) dialog.current?.showModal()
  }, [form, data])
  function reset() {
    filter('')
    state('')
    search('')
    start('')
    end('')
  }
  function go(t: string) {
    show(t)
    reset()
    note('')
  }
  function edit(action: string, order?: Order, vendor?: Vendor) {
    report('')
    note('')
    open({ id: crypto.randomUUID(), action, order, vendor })
  }
  async function save(e: React.FormEvent<HTMLFormElement>) {
    e.preventDefault()
    if (!form || busy) return
    const { id, action, order, vendor } = form
    const fields = Object.fromEntries(new FormData(e.currentTarget))
    const body = {
      request_id: id,
      action,
      ...fields,
      ...(order ? { number: order.number, revision: order.revision } : {}),
      ...(action === 'supplier'
        ? { active: fields.active === 'on', revision: vendor?.revision || 0 }
        : {}),
    }
    wait(true)
    report('')
    try {
      const r = await fetch(url, {
        method: 'POST',
        headers: {
          Authorization: 'Bearer ' + token,
          'Content-Type': 'application/json',
        },
        body: JSON.stringify(body),
      })
      if (!r.ok) {
        const err = await r.json().catch(() => ({}))
        report(
          typeof err.detail === 'string'
            ? err.detail
            : 'Girdiğiniz tarih, miktar ve fiyatı kontrol edin.',
        )
        return
      }
      open(undefined)
      go(
        action === 'supplier'
          ? 'suppliers'
          : action === 'delivery'
            ? 'receipts'
            : 'orders',
      )
      note(
        action === 'delivery'
          ? 'Teslimat kaydedildi. Hammadde seçilen depoya eklendi.'
          : action === 'order'
            ? 'Sipariş açıldı. Teslim alınana kadar stok değişmez.'
            : 'Kaydedildi.',
      )
      reload((n) => n + 1)
    } catch {
      report(
        'Onay alınamadı. Aynı formu değiştirmeden tekrar gönderebilirsiniz.',
      )
    } finally {
      wait(false)
    }
  }
  if (!data)
    return (
      <p>
        {error ? 'Satın alma verileri alınamadı.' : 'Yükleniyor…'}
        {error && <button onClick={() => reload((n) => n + 1)}>Yenile</button>}
      </p>
    )
  if (!data.write)
    return (
      <div className="mg-box">
        <h2>Yönetici erişimi gerekli</h2>
        <p>
          Firma ve fiyat bilgileri şirket ve fabrika yöneticilerine açıktır.
          Teslim alınan miktarları stok ekranından izleyebilirsiniz.
        </p>
        <a href="#stock">Stokları aç ↗</a>
      </div>
    )
  const match = (...vals: (string | undefined)[]) =>
    lower(vals.join(' ')).includes(lower(q))
  const period = (d: string) => (!from || d >= from) && (!until || d <= until)
  const selected = (s: string) => !supplier || supplier === s
  const vendors = data.suppliers.filter((s) =>
    match(s.code, s.name, s.contact, s.email, s.phone),
  )
  const enabled = data.suppliers.filter((s) => s.active)
  const orders = data.orders.filter(
    (o) =>
      selected(o.supplier) &&
      period(o.ordered) &&
      match(o.number, o.supplier_name, o.material, o.note) &&
      (!status || status === o.status),
  )
  const receipts = data.receipts.filter(
    (r) =>
      selected(r.supplier) &&
      period(r.received) &&
      match(r.material, r.number, r.supplier_name, r.lot, r.document, r.depot),
  )
  const priceGroups = new Map<string, Receipt[]>()
  for (const r of receipts) {
    const key = JSON.stringify([lower(r.material), r.supplier])
    if (!priceGroups.has(key)) priceGroups.set(key, [])
    priceGroups.get(key)!.push(r)
  }
  const o = form?.order,
    v = form?.vendor,
    a = form?.action
  const newVendor = tab === 'suppliers' || !enabled.length
  const number = (
    name: string,
    label: string,
    initial?: string,
    max?: string,
  ) => (
    <label>
      {label}
      <input
        name={name}
        type="number"
        inputMode="decimal"
        required
        min={name === 'price' ? '0.0001' : '0.001'}
        max={max}
        step={name === 'price' ? '0.0001' : '0.001'}
        defaultValue={initial}
      />
    </label>
  )
  const text = (
    name: string,
    label: string,
    def = '',
    required = true,
    len = 48,
    type = 'text',
  ) => (
    <label>
      {label}
      <input
        name={name}
        type={type}
        defaultValue={def}
        required={required}
        maxLength={len}
        readOnly={name === 'code' && !!v}
      />
    </label>
  )
  const picker = (
    title: string,
    key: string,
    value: string,
    min?: string,
    max?: string,
  ) => (
    <label>
      {title}
      <input
        type="date"
        required
        name={key}
        min={min}
        max={max}
        defaultValue={value}
      />
    </label>
  )
  return (
    <section className="buy">
      <div className="mes-row">
        <a href="#stock">Depoya git ↗</a>
        <button
          aria-label="Satın almayı yenile"
          onClick={() => reload((n) => n + 1)}
        >
          <RefreshCw size={16} />
        </button>
        <button
          className="mes-go"
          onClick={() => edit(newVendor ? 'supplier' : 'order')}
        >
          <Plus size={16} />
          {newVendor ? 'Tedarikçi' : 'Sipariş'}
        </button>
      </div>
      <div className="mes-nums">
        <div>
          <span>Açık sipariş</span>
          <b>{data.orders.filter(active).length}</b>
        </div>
        <div>
          <span>Geciken</span>
          <b>
            {data.orders.filter((o) => active(o) && o.due < today()).length}
          </b>
        </div>
        <div>
          <span>Teslim alınan</span>
          <b>{kg(total(data.receipts, 'kg'))}</b>
        </div>
        <div>
          <span>Toplam alım</span>
          <b>{tl(total(data.receipts, 'amount'))}</b>
        </div>
      </div>
      <div className="mes-tabs">
        {tabs.map(([key, title, Icon]) => (
          <button key={key} aria-pressed={tab === key} onClick={() => go(key)}>
            <Icon size={16} />
            {title}
          </button>
        ))}
      </div>
      {notice && (
        <p className="mes-ok" role="status">
          {notice}
        </p>
      )}
      <div className="mes-filters">
        <label>
          Ara
          <input
            type="search"
            placeholder={
              tab === 'suppliers'
                ? 'Firma, kod, kişi'
                : 'Firma, malzeme, sipariş'
            }
            value={q}
            onChange={(e) => search(e.target.value)}
          />
        </label>
        {tab !== 'suppliers' && (
          <>
            <label>
              Tedarikçi
              <select value={supplier} onChange={(e) => filter(e.target.value)}>
                <option value="">Tümü</option>
                {data.suppliers.map((s) => (
                  <option key={s.code} value={s.code}>
                    {s.name}
                  </option>
                ))}
              </select>
            </label>
            {tab === 'orders' && (
              <label>
                Durum
                <select value={status} onChange={(e) => state(e.target.value)}>
                  <option value="">Tümü</option>
                  {Object.entries(states).map(([k, l]) => (
                    <option key={k} value={k}>
                      {l}
                    </option>
                  ))}
                </select>
              </label>
            )}
            <label>
              {tab === 'orders' ? 'Sipariş' : 'Teslim'} başlangıcı
              <input
                type="date"
                value={from}
                max={until || undefined}
                onChange={(e) => start(e.target.value)}
              />
            </label>
            <label>
              Bitiş
              <input
                type="date"
                value={until}
                min={from}
                onChange={(e) => end(e.target.value)}
              />
            </label>
          </>
        )}
        {(q || status || supplier || from || until) && (
          <button onClick={reset}>Temizle</button>
        )}
      </div>
      {!data.suppliers.length ? (
        <div className="mg-box mes-empty">
          <Building2 size={36} />
          <h2>İlk tedarikçinizi ekleyin</h2>
          <p>
            Önce firma kartını açın, sonra malzeme ve fiyatı içeren bir sipariş
            oluşturun. Stok yalnızca teslim aldığınızda artar.
          </p>
          <button className="mes-go" onClick={() => edit('supplier')}>
            Tedarikçi ekle
          </button>
        </div>
      ) : (
        <>
          {tab === 'prices' && (
            <p>
              Her malzeme için teslim fiyatları gösterilir. Ortalama, teslim
              alınan kilogramlara göre ağırlıklandırılır.
            </p>
          )}
          {tab === 'receipts' && (
            <p>
              Listelenen teslimatlar · {kg(total(receipts, 'kg'))} ·{' '}
              {tl(total(receipts, 'amount'))}
            </p>
          )}
          <div className="mes-grid">
            {tab === 'suppliers'
              ? vendors.map((s) => {
                  const rs = data.receipts.filter((r) => r.supplier === s.code)
                  return (
                    <article key={s.code} className="mg-box">
                      <div className="mes-row">
                        <span>{s.code}</span>
                        <span className="mes-badge">
                          {s.active ? 'Aktif' : 'Pasif'}
                        </span>
                      </div>
                      <h2>{s.name}</h2>
                      <p>
                        {[s.contact, s.phone, s.email]
                          .filter(Boolean)
                          .join(' · ')}
                      </p>
                      <p>
                        {rs.length} teslimat · {tl(total(rs, 'amount'))}
                      </p>
                      <div className="mes-actions">
                        {s.active && (
                          <button
                            className="mes-go"
                            onClick={() => edit('order', undefined, s)}
                          >
                            Sipariş aç
                          </button>
                        )}
                        <button onClick={() => edit('supplier', undefined, s)}>
                          Düzenle
                        </button>
                        <button
                          onClick={() => {
                            go('receipts')
                            filter(s.code)
                          }}
                        >
                          Geçmiş
                        </button>
                      </div>
                    </article>
                  )
                })
              : tab === 'orders'
                ? orders.map((r) => (
                    <article key={r.number} className="mg-box">
                      <div className="mes-row">
                        <b>{r.number}</b>
                        <span
                          className={
                            'mes-badge ' +
                            (active(r) && r.due < today() ? 'paused' : '')
                          }
                        >
                          {states[r.status]}
                          {active(r) && r.due < today() ? ' · Gecikti' : ''}
                        </span>
                      </div>
                      <h2>{r.material}</h2>
                      <p>
                        {r.supplier_name} · {date(r.ordered)}
                      </p>
                      <b>
                        {kg(r.kg)} × {tl(r.price, true)} ·{' '}
                        {tl(+r.kg * +r.price)}
                      </b>
                      <p>Planlanan teslim · {date(r.due)}</p>
                      <progress value={+r.delivered} max={+r.kg} />
                      <p>
                        Gelen {kg(r.delivered)} ·{' '}
                        {r.status === 'closed' ? 'İptal' : 'Kalan'}{' '}
                        {kg(r.remaining)}
                      </p>
                      <p>
                        {r.note} {r.reason}
                      </p>
                      <div className="mes-actions">
                        {active(r) && (
                          <>
                            <button
                              className="mes-go"
                              onClick={() => edit('delivery', r)}
                            >
                              Teslim al
                            </button>
                            <button onClick={() => edit('close', r)}>
                              Kalanı kapat
                            </button>
                          </>
                        )}
                        {+r.delivered > 0 && (
                          <button
                            onClick={() => {
                              go('receipts')
                              search(r.number)
                            }}
                          >
                            Teslimatlar
                          </button>
                        )}
                      </div>
                    </article>
                  ))
                : tab === 'receipts'
                  ? receipts.map((r, i) => (
                      <article className="mg-box" key={i}>
                        <div className="mes-row">
                          <strong>{r.supplier_name}</strong>
                          <span>{date(r.received)}</span>
                        </div>
                        <h2>{r.material}</h2>
                        <p>
                          {r.number} · Belge {r.document}
                        </p>
                        <b>
                          {kg(r.kg)} × {tl(r.price, true)} · {tl(r.amount)}
                        </b>
                        <p>
                          {r.depot} · Lot {r.lot}
                        </p>
                        {+r.price !== +r.quoted && (
                          <p>
                            Sipariş fiyatı {tl(r.quoted, true)} · Fark{' '}
                            {tl(+r.price - +r.quoted, true)}
                          </p>
                        )}
                      </article>
                    ))
                  : Array.from(priceGroups.entries())
                      .sort(
                        ([, x], [, y]) =>
                          x[0].material.localeCompare(y[0].material, 'tr') ||
                          +x[0].price - +y[0].price,
                      )
                      .map(([key, rs]) => (
                        <article className="mg-box" key={key}>
                          <h2>{rs[0].material}</h2>
                          <p>{rs[0].supplier_name}</p>
                          <b>Son fiyat {tl(rs[0].price, true)}</b>
                          <p>
                            Ortalama{' '}
                            {tl(total(rs, 'amount') / total(rs, 'kg'), true)} ·{' '}
                            {kg(total(rs, 'kg'))}
                          </p>
                          <details>
                            <summary>Fiyat geçmişi ({rs.length})</summary>
                            {rs.map((r, i) => (
                              <p key={i}>
                                {date(r.received)} · {tl(r.price, true)} ·{' '}
                                {kg(r.kg)} · {r.document}
                              </p>
                            ))}
                          </details>
                        </article>
                      ))}
          </div>
          {!(
            tab === 'suppliers' ? vendors : tab === 'orders' ? orders : receipts
          ).length && <p>Bu seçimde kayıt bulunmuyor.</p>}
        </>
      )}
      {form && (
        <dialog
          ref={dialog}
          aria-labelledby="buy-title"
          onCancel={(e) => {
            e.preventDefault()
            if (!busy) open(undefined)
          }}
        >
          <form onSubmit={save}>
            <div className="mes-row">
              <h2 id="buy-title">
                {a === 'supplier' && v ? 'Firma kartı' : names[form.action]}
              </h2>
              <button
                type="button"
                aria-label="Kapat"
                disabled={busy}
                onClick={() => open(undefined)}
              >
                <X size={18} />
              </button>
            </div>
            {o && (
              <p>
                {o.number} · {o.supplier_name} · {o.material} · Kalan{' '}
                {kg(o.remaining)}
              </p>
            )}
            {a === 'supplier' ? (
              <>
                {text('code', 'Firma kodu', v?.code)}
                {text('name', 'Firma adı', v?.name, true, 120)}
                {text(
                  'contact',
                  'Yetkili kişi (isteğe bağlı)',
                  v?.contact,
                  false,
                  100,
                )}
                {text(
                  'phone',
                  'Telefon (isteğe bağlı)',
                  v?.phone,
                  false,
                  40,
                  'tel',
                )}
                {text(
                  'email',
                  'E-posta (isteğe bağlı)',
                  v?.email,
                  false,
                  160,
                  'email',
                )}
                <label className="buy-active">
                  <input
                    type="checkbox"
                    defaultChecked={v?.active ?? true}
                    name="active"
                  />{' '}
                  Yeni siparişlere açık
                </label>
              </>
            ) : a === 'order' ? (
              <>
                <label>
                  Tedarikçi
                  <select
                    required
                    name="supplier"
                    defaultValue={v?.code || supplier || ''}
                  >
                    <option value="">Firma seçin</option>
                    {enabled.map((s) => (
                      <option key={s.code} value={s.code}>
                        {s.name}
                      </option>
                    ))}
                  </select>
                </label>
                {text('number', 'Sipariş numarası')}
                {text('material', 'Hammadde adı', '', true, 80)}
                <div className="mes-pair">
                  {number('kg', 'Miktar (kg)')}
                  {number('price', 'Net fiyat (TL/kg)')}
                </div>
                {picker(
                  'Sipariş tarihi',
                  'ordered',
                  today(),
                  undefined,
                  today(),
                )}
                {picker('Planlanan teslim', 'due', today())}
                {text('note', 'Not (isteğe bağlı)', '', false, 160)}
                <p>
                  Her sipariş bir hammadde içindir. Stok teslim sırasında artar.
                </p>
              </>
            ) : a === 'delivery' && o ? (
              <>
                {picker(
                  'Teslim tarihi',
                  'received',
                  today(),
                  o.ordered,
                  today(),
                )}
                {text('document', 'İrsaliye / fatura numarası')}
                {text('lot', 'Parti / lot numarası', '', true, 60)}
                <label>
                  Depo
                  <select required name="depot" defaultValue="Hammadde">
                    {data.depots.map((d) => (
                      <option key={d}>{d}</option>
                    ))}
                  </select>
                </label>
                {number('kg', 'Teslim alınan (kg)', o.remaining, o.remaining)}
                {number('price', 'Gerçek net fiyat (TL/kg)', o.price)}
                <p>
                  Kaydettiğiniz miktar doğrudan stoklara eklenir. Kısmi teslim
                  için miktarı azaltın.
                </p>
              </>
            ) : (
              <>
                {text('reason', 'Kapatma nedeni', '', true, 160)}
                <p>
                  Kalan miktar iptal edilir. Önceki teslimatlar ve stoklar
                  korunur.
                </p>
              </>
            )}
            {problem && <p role="alert">{problem}</p>}
            <button className="mes-go" disabled={busy}>
              {busy
                ? 'Kaydediliyor…'
                : a === 'delivery'
                  ? 'Teslim al ve depoya ekle'
                  : a === 'close'
                    ? 'Kalanı iptal et'
                    : 'Kaydet'}
            </button>
          </form>
        </dialog>
      )}
    </section>
  )
}
