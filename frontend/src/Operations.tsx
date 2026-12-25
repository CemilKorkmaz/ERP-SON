import React, { useEffect, useState, useRef } from 'react'
import { RefreshCw, Plus, X, Download } from 'lucide-react'
import './operations.css'
type Row = {
  id: string
  code: string
  name: string
  active: boolean
  revision: number
  detail: string
  day: string
  document: string
  customer: string
  depot: string
  lot: string
  material: string
  kg: string
  price: string
  amount: string
  cost: string
  margin: string
  verdict: string
  test: string
  inspector: string
  result: string
  employee: string
  station: string
  start: string
  end: string
  shift: string
  minutes: number
  cancelled: string
  owner: string
  completed: string
  category: string
  note: string
  batch: string
  input_cost: string
  loss: string
  scrap: string
  good: string
  recorded: string
}
type Data = {
  write: boolean
  items: Row[]
  customer: Row[]
  employee: Row[]
  shipment: Row[]
  shift: Row[]
  quality: Row[]
  expense: Row[]
  maintenance: Row[]
  production: Row[]
  totals: Record<string, string>
}
const tabs: Record<string, string[]> = {
  sales: ['shipment', 'customer'],
  staff: ['shift', 'employee'],
  quality: ['items', 'quality'],
  reports: ['summary', 'expense', 'production', 'analysis'],
  maintenance: ['maintenance', 'done'],
}
const labels: Record<string, string> = {
  shipment: 'Sevkiyatlar',
  customer: 'Müşteriler',
  shift: 'Vardiyalar',
  employee: 'Personel',
  items: 'Mamul lotları',
  quality: 'Kontrol geçmişi',
  summary: 'Dönem özeti',
  expense: 'Giderler',
  production: 'Üretim',
  analysis: 'Satış analizi',
  maintenance: 'Açık bakımlar',
  done: 'Tamamlananlar',
}
const titles: Record<string, string> = {
  shipment: 'Sevkiyat',
  customer: 'Müşteri',
  employee: 'Personel',
  shift: 'Vardiya',
  quality: 'Kalite kontrol',
  cancel: 'Vardiya iptali',
  expense: 'Gider',
  maintenance: 'Bakım planı',
  complete: 'Bakımı tamamla',
}
const verdict: Record<string, string> = {
  pass: 'Uygun',
  pending: 'Kontrol bekliyor',
  hold: 'Beklet',
  reject: 'Ret',
}
const today = () => new Date(Date.now() + 10800000).toISOString().slice(0, 10)
const date = (s: string) => s.slice(0, 10).split('-').reverse().join('.')
const fmt = (v: string | number) =>
  Number(v).toLocaleString('tr-TR', { maximumFractionDigits: 4 })
const money = (v: string | number) => fmt(v) + ' TL'
const metrics: Record<string, string> = {
  shipment_amount: 'Net satış',
  shipment_cost: 'Satılan mamul maliyeti',
  shipment_margin: 'Malzeme sonrası marj',
  production_loss: 'Fire maliyeti',
  expense_amount: 'Ek giderler',
  contribution: 'Dönem katkısı',
  production_input_cost: 'Üretime giren malzeme',
  production_good: 'Mamul (kg)',
  production_scrap: 'Fire (kg)',
  shipment_kg: 'Sevk (kg)',
}
function csv(name: string, rows: string[][]) {
  const blob = new Blob(
    [
      '\ufeff' +
        rows
          .map((row) =>
            row
              .map(
                (v) =>
                  '"' +
                  (/^[\s]*[=+@-]/.test(v) && !/^-[\d.,]+$/.test(v) ? "'" : '') +
                  v.replace(/"/g, '""') +
                  '"',
              )
              .join(';'),
          )
          .join('\r\n'),
    ],
    { type: 'text/csv;charset=utf-8' },
  )
  const link = document.createElement('a')
  link.href = URL.createObjectURL(blob)
  link.download = name + '.csv'
  link.click()
  setTimeout(() => URL.revokeObjectURL(link.href), 1000)
}
export default function Operations({
  page,
  tenant,
  factory,
  token,
}: {
  page: string
  tenant: string
  factory: string
  token: string
}) {
  const [person, choose] = useState(''),
    [since, after] = useState(''),
    [until, before] = useState('')
  const [selected, select] = useState(''),
    [data, set] = useState<Data>(),
    [version, refresh] = useState(0),
    [error, fail] = useState(false)
  const [start, from] = useState(today().slice(0, 8) + '01'),
    [end, to] = useState(today()),
    [q, search] = useState('')
  const [form, open] = useState<{ id: string; action: string; row?: Row }>(),
    [busy, wait] = useState(false),
    [msg, note] = useState(''),
    [problem, report] = useState('')
  const [sku, pick] = useState('')
  const dialog = useRef<HTMLDialogElement>(null)
  const url = '/api/operations/' + tenant + '/' + factory
  const tab = tabs[page].includes(selected) ? selected : tabs[page][0]
  useEffect(() => {
    let active = true
    async function read() {
      try {
        const res = await fetch(url + '?start=' + start + '&end=' + end, {
          headers: { Authorization: 'Bearer ' + token },
          cache: 'no-store',
        })
        if (!res.ok) throw Error()
        const info = await res.json()
        if (active) {
          set(info)
          fail(false)
          if (!info.write) open(undefined)
        }
      } catch {
        if (active) {
          set(undefined)
          fail(true)
        }
      }
    }
    if (start && end && start <= end) void read()
    const timer = setInterval(() => {
      if (!document.hidden && !dialog.current && start && end && start <= end)
        void read()
    }, 30000)
    return () => {
      active = false
      clearInterval(timer)
    }
  }, [url, token, version, start, end])
  useEffect(() => {
    if (form) dialog.current?.showModal()
  }, [form, data])
  const edit = (action: string, row?: Row) => {
    note('')
    report('')
    pick('')
    open({ action, row, id: crypto.randomUUID() })
  }
  const go = (key: string) => {
    choose('')
    after('')
    before('')
    select(key)
    search('')
    note('')
  }
  const a = form?.action,
    r = form?.row
  const key = (x: Row) => JSON.stringify([x.depot, x.material, x.lot])
  const approved = data?.items?.filter((x) => x.verdict === 'pass') || []
  const chosen = approved.find((x) => key(x) === sku)
  async function save(e: React.FormEvent<HTMLFormElement>) {
    e.preventDefault()
    if (!form || busy) return
    const fields = Object.fromEntries(new FormData(e.currentTarget))
    const batch = a === 'shipment' ? chosen : r
    const body = {
      ...fields,
      action: a,
      request_id: form.id,
      ...(a === 'customer' || a === 'employee'
        ? { active: fields.active === 'on', revision: r?.revision || 0 }
        : {}),
      ...(a === 'cancel' ? { assignment: r?.id } : {}),
      ...(a === 'complete' ? { ticket: r?.id } : {}),
      ...(a === 'quality' || a === 'shipment'
        ? {
            material: batch?.material,
            lot: batch?.lot,
            revision: batch?.revision,
          }
        : {}),
      ...(a === 'shipment' ? { depot: chosen?.depot } : {}),
    }
    wait(true)
    report('')
    try {
      const res = await fetch(url, {
        method: 'POST',
        headers: {
          Authorization: 'Bearer ' + token,
          'Content-Type': 'application/json',
        },
        body: JSON.stringify(body),
      })
      if (!res.ok) {
        const d = await res.json()
        report(
          typeof d.detail === 'string'
            ? d.detail
            : 'Alanları ve işlem yetkinizi kontrol edin.',
        )
        return
      }
      open(undefined)
      go(a === 'cancel' ? 'shift' : a === 'complete' ? 'done' : a!)
      note(
        a === 'shipment'
          ? 'Sevkiyat kaydedildi ve mamul stoğu güncellendi.'
          : 'Kayıt tamamlandı.',
      )
      refresh((v) => v + 1)
    } catch {
      report('Sonuç doğrulanamadı. Aynı formdan tekrar deneyin.')
    } finally {
      wait(false)
    }
  }
  if (!start || !end || start > end)
    return (
      <button
        onClick={() => {
          from(today().slice(0, 8) + '01')
          to(today())
        }}
      >
        Geçersiz aralık · Bu aya dön
      </button>
    )
  if (error)
    return (
      <button onClick={() => refresh((v) => v + 1)}>
        Veriler alınamadı · Tekrar dene
      </button>
    )
  if (!data) return <p>Yükleniyor…</p>
  if (!data.write)
    return (
      <div className="mg-box">
        <h2>Yönetici erişimi gerekli</h2>
        <p>Bu bölüm şirket ve fabrika yöneticilerine açıktır.</p>
        <a href="#stock">Stok miktarlarını gör ↗</a>
      </div>
    )
  const active = (x: Row) => x.active
  const customers = data.customer.filter(active),
    staff = data.employee.filter(active)
  const action =
    page === 'reports'
      ? 'expense'
      : page === 'maintenance'
        ? 'maintenance'
        : page === 'sales' && !customers.length
          ? 'customer'
          : page === 'staff' && !staff.length
            ? 'employee'
            : tab
  const source =
    tab === 'done'
      ? data.maintenance.filter((x) => x.completed)
      : tab === 'maintenance'
        ? data.maintenance.filter((x) => !x.completed)
        : tab === 'summary'
          ? []
          : tab === 'analysis'
            ? data.shipment
            : data[
                tab as
                  | 'shipment'
                  | 'customer'
                  | 'shift'
                  | 'employee'
                  | 'items'
                  | 'quality'
                  | 'expense'
                  | 'production'
              ]
  const rows = source
    .filter(
      (x) =>
        (page !== 'reports' || (x.day >= start && x.day <= end)) &&
        (!person || (tab === 'shift' ? x.employee : x.customer) === person) &&
        (!since || x.day >= since) &&
        (!until || x.day <= until) &&
        [
          x.document,
          x.material,
          x.lot,
          x.day,
          x.code,
          x.name,
          x.detail,
          x.station,
          x.shift,
          x.category,
          x.note,
          x.owner,
          x.inspector,
          x.test,
          x.result,
          x.batch,
          x.depot,
          x.employee,
          x.customer,
        ]
          .join(' ')
          .toLocaleLowerCase('tr')
          .includes(q.trim().toLocaleLowerCase('tr')),
    )
    .reverse()
  if (tab === 'shift' || tab === 'maintenance')
    rows.sort((a, b) => (a.day + a.start).localeCompare(b.day + b.start))
  const totals = data.totals
  const stats =
    page === 'sales'
      ? [
          ['Müşteri', customers.length],
          [
            'Satış (TL)',
            fmt(
              rows
                .filter((x) => x.amount)
                .reduce((v, x) => v + Number(x.amount), 0),
            ),
          ],
          ['Onaylı lot / depo', approved.length],
          ['Sevk (kg)', fmt(rows.reduce((v, x) => v + Number(x.kg || 0), 0))],
        ]
      : page === 'staff'
        ? [
            ['Aktif personel', staff.length],
            [
              'Planlanan saat',
              fmt(
                data.shift
                  .filter((x) => !x.cancelled && x.day >= today())
                  .reduce((v, x) => v + x.minutes, 0) / 60,
              ),
            ],
          ]
        : page === 'quality'
          ? Object.entries(verdict).map(([k, v]) => [
              v + ' (kg)',
              fmt(
                data.items
                  .filter((x) => x.verdict === k)
                  .reduce((v, x) => v + Number(x.kg), 0),
              ),
            ])
          : page === 'maintenance'
            ? [
                ['Açık', data.maintenance.filter((x) => !x.completed).length],
                [
                  'Geciken',
                  data.maintenance.filter(
                    (x) => !x.completed && x.day < today(),
                  ).length,
                ],
              ]
            : []
  const input = (
    name: string,
    label: string,
    type = 'text',
    value = '',
    maxLength = 120,
    required = true,
  ) => (
    <label>
      {label}
      <input
        name={name}
        type={type}
        defaultValue={value}
        maxLength={maxLength}
        required={required}
        readOnly={name === 'code' && !!r}
        max={
          type === 'date' && !['maintenance', 'shift'].includes(a!)
            ? today()
            : undefined
        }
      />
    </label>
  )
  const day = input(
    'day',
    a === 'shipment' ? 'Satış ve sevk tarihi' : 'Tarih',
    'date',
    today(),
  )
  const doc = input(
    'document',
    a === 'shipment' ? 'Sevk belgesi / irsaliye no' : 'Kayıt numarası',
    'text',
    '',
    48,
  )
  const amount = (name: string, label: string, step: string, max?: string) => (
    <label>
      {label}
      <input
        type="number"
        inputMode="decimal"
        name={name}
        required
        min={step}
        max={max}
        step={step}
      />
    </label>
  )
  const cardSelect = (name: string, list: Row[]) => (
    <label>
      {titles[name]}
      <select name={name} required defaultValue="">
        <option value="">Seçin</option>
        {list.map((x) => (
          <option key={x.code} value={x.code}>
            {x.code} · {x.name}
          </option>
        ))}
      </select>
    </label>
  )
  function download() {
    const summary = [
      ['Başlangıç', 'Bitiş', 'Gösterge', 'Değer'],
      ...Object.entries(metrics).map(([k, v]) => [
        start,
        end,
        v,
        totals[k].replace('.', ','),
      ]),
    ]
    const list =
      tab === 'expense'
        ? ['day', 'document', 'category', 'note', 'amount']
        : tab === 'production'
          ? ['day', 'batch', 'shift', 'good', 'scrap', 'input_cost', 'loss']
          : [
              'day',
              'document',
              'name',
              'material',
              'lot',
              'depot',
              'kg',
              'price',
              'amount',
              'cost',
              'margin',
            ]
    const names: Record<string, string> = {
      day: 'Tarih',
      document: 'Belge',
      category: 'Grup',
      note: 'Not',
      amount: 'Tutar TL',
      batch: 'Parti',
      shift: 'Vardiya',
      good: 'Mamul kg',
      scrap: 'Fire kg',
      input_cost: 'Girdi TL',
      loss: 'Fire TL',
      name: 'Müşteri',
      material: 'Ürün',
      lot: 'Lot',
      depot: 'Depo',
      kg: 'Sevk kg',
      price: 'TL/kg',
      cost: 'Maliyet TL',
      margin: 'Marj TL',
    }
    csv(
      labels[tab] + '-' + start + '-' + end,
      tab === 'summary'
        ? summary
        : [
            list.map((k) => names[k]),
            ...rows.map((x) =>
              list.map((k) => {
                const v = String(x[k as keyof Row])
                return [
                  'kg',
                  'amount',
                  'good',
                  'scrap',
                  'input_cost',
                  'loss',
                  'price',
                  'cost',
                  'margin',
                ].includes(k)
                  ? v.replace('.', ',')
                  : v
              }),
            ),
          ],
    )
  }
  return (
    <section className="buy ops">
      <div className="mes-row">
        <a
          href={
            page === 'sales'
              ? '#quality'
              : page === 'quality'
                ? '#sales'
                : page === 'reports'
                  ? '#sales'
                  : '#mes'
          }
        >
          {page === 'sales'
            ? 'Kalite kontrol'
            : page === 'quality' || page === 'reports'
              ? 'Satış'
              : 'Üretim'}{' '}
          ↗
        </a>
        <button aria-label="Yenile" onClick={() => refresh((v) => v + 1)}>
          <RefreshCw size={16} />
        </button>
        {page !== 'quality' && (
          <button
            className="mes-go"
            onClick={() => edit(action)}
            disabled={action === 'shipment' && !approved.length}
          >
            <Plus size={16} />
            {titles[action]}
          </button>
        )}
      </div>
      {page === 'sales' && !approved.length && (
        <p>
          Sevk için önce Kalite kontrol bölümünde bir mamul lotunu onaylayın.
        </p>
      )}
      {page === 'staff' && (
        <p>
          Vardiya adını MES kaydıyla aynı girin. Saatler Türkiye saatidir.
          Personel kartları kullanıcı hesabı açmaz.
        </p>
      )}
      {page === 'reports' && (
        <div className="mes-filters">
          <label>
            Başlangıç
            <input
              type="date"
              value={start}
              max={end}
              onChange={(e) => {
                if (
                  e.target.value &&
                  e.target.value !== start &&
                  e.target.value <= end
                ) {
                  from(e.target.value)
                  set(undefined)
                }
              }}
            />
          </label>
          <label>
            Bitiş
            <input
              type="date"
              min={start}
              value={end}
              onChange={(e) => {
                if (e.target.value !== end && e.target.value >= start) {
                  to(e.target.value)
                  set(undefined)
                }
              }}
            />
          </label>
          <button onClick={download}>
            <Download size={16} />
            CSV
          </button>
        </div>
      )}
      {tab !== 'customer' && stats.length > 0 && (
        <div className="mes-nums">
          {stats.map(([label, value]) => (
            <div key={label}>
              <span>{label}</span>
              <b>{value}</b>
            </div>
          ))}
        </div>
      )}
      <div className="mes-tabs">
        {tabs[page].map((k) => (
          <button key={k} aria-pressed={tab === k} onClick={() => go(k)}>
            {labels[k]}
          </button>
        ))}
      </div>
      {msg && (
        <p className="mes-ok" role="status">
          {msg}
        </p>
      )}
      {tab === 'summary' ? (
        <>
          <div className="mes-nums">
            {Object.entries(metrics).map(([k, v]) => (
              <div key={k}>
                <span>{v}</span>
                <b>{v.includes('kg') ? fmt(totals[k]) : money(totals[k])}</b>
              </div>
            ))}
          </div>
          <p>
            Katkı = net satış − satılan mamulün malzeme maliyeti − dönem firesi
            − ek giderler. KDV, vergi ve girilmeyen giderler hariçtir. Hammadde
            alışlarını tekrar gider yazmayın.
          </p>
        </>
      ) : (
        <>
          <div className="mes-filters">
            {['shipment', 'shift', 'analysis'].includes(tab) && (
              <label>
                {tab === 'shift' ? 'Personel' : 'Müşteri'}
                <select value={person} onChange={(e) => choose(e.target.value)}>
                  <option value="">Tümü</option>
                  {(tab === 'shift' ? data.employee : data.customer).map(
                    (x) => (
                      <option key={x.code} value={x.code}>
                        {x.code} · {x.name}
                      </option>
                    ),
                  )}
                </select>
              </label>
            )}
            {['shipment', 'shift', 'quality', 'maintenance', 'done'].includes(
              tab,
            ) && (
              <>
                <label>
                  Başlangıç
                  <input
                    type="date"
                    value={since}
                    max={until || undefined}
                    onChange={(e) => after(e.target.value)}
                  />
                </label>
                <label>
                  Bitiş
                  <input
                    type="date"
                    value={until}
                    min={since || undefined}
                    onChange={(e) => before(e.target.value)}
                  />
                </label>
              </>
            )}
            <label>
              Ara
              <input
                type="search"
                value={q}
                placeholder="Ad, kod, lot veya tarih"
                onChange={(e) => search(e.target.value)}
              />
            </label>
          </div>
          {!rows.length && (
            <div className="mg-box mes-empty">
              {tab === 'items'
                ? 'Stokta mamul bulunmuyor. MES üretimi kaydedildiğinde lotlar burada görünür.'
                : 'Bu seçimde kayıt bulunmuyor.'}
            </div>
          )}
          <div className="mes-grid">
            {rows.map((x) => (
              <article className="mg-box" key={x.id || key(x)}>
                <div className="mes-row">
                  <span className="mes-badge">
                    {x.document || x.code || x.batch || x.lot || x.shift}
                  </span>
                  {x.day && <small>{date(x.day)}</small>}
                </div>
                {['shipment', 'analysis'].includes(tab) ? (
                  <>
                    <h2>{x.name}</h2>
                    <p>
                      {x.material} · {x.lot} · {x.depot}
                    </p>
                    <b>
                      {fmt(x.kg)} kg × {money(x.price)}/kg
                    </b>
                    <p>
                      Satış {money(x.amount)} · Maliyet {money(x.cost)}
                    </p>
                    <strong>Marj {money(x.margin)}</strong>
                  </>
                ) : tab === 'employee' || tab === 'customer' ? (
                  <>
                    <h2>{x.name}</h2>
                    <p>
                      {x.detail} · {x.active ? 'Aktif' : 'Pasif'}
                    </p>
                    <div className="mes-actions">
                      <button onClick={() => edit(tab, x)}>Düzenle</button>
                      <button
                        onClick={() => {
                          go(tab === 'employee' ? 'shift' : 'shipment')
                          choose(x.code)
                        }}
                      >
                        Geçmiş
                      </button>
                    </div>
                  </>
                ) : tab === 'items' || tab === 'quality' ? (
                  <>
                    <h2>{x.material}</h2>
                    <b>{verdict[x.verdict]}</b>
                    {tab === 'items' ? (
                      <>
                        <p>
                          {x.depot} · {fmt(x.kg)} kg
                        </p>
                        <button onClick={() => edit('quality', x)}>
                          Kontrol kaydet
                        </button>
                      </>
                    ) : (
                      <>
                        <p>
                          {x.test} · {x.result}
                        </p>
                        <p>
                          {x.inspector} · {x.recorded.slice(11, 16)}
                        </p>
                      </>
                    )}
                  </>
                ) : tab === 'shift' ? (
                  <>
                    <h2>
                      {x.name} · {x.station}
                    </h2>
                    <p>
                      {x.start.slice(0, 5)} – {x.end.slice(0, 5)}{' '}
                      {x.end < x.start ? '(+1 gün)' : ''} ·{' '}
                      {fmt(x.minutes / 60)} saat
                    </p>
                    {x.cancelled ? (
                      <p>İptal · {x.cancelled}</p>
                    ) : (
                      <button onClick={() => edit('cancel', x)}>
                        Vardiyayı iptal et
                      </button>
                    )}
                  </>
                ) : tab === 'production' ? (
                  <>
                    <h2>Vardiya {x.shift}</h2>
                    <p>
                      {fmt(x.good)} kg mamul · {fmt(x.scrap)} kg fire
                    </p>
                    <p>
                      Girdi {money(x.input_cost)} · Fire {money(x.loss)}
                    </p>
                  </>
                ) : tab === 'expense' ? (
                  <>
                    <h2>
                      {x.category} · {money(x.amount)}
                    </h2>
                    <p>{x.note}</p>
                  </>
                ) : (
                  <>
                    <h2>{x.station}</h2>
                    <p>
                      {x.owner} · {x.note}
                    </p>
                    {x.completed ? (
                      <p>
                        {date(x.completed)} · {x.result}
                      </p>
                    ) : (
                      <>
                        {x.day < today() && <p>Gecikti</p>}
                        <button onClick={() => edit('complete', x)}>
                          Tamamla
                        </button>
                      </>
                    )}
                  </>
                )}
              </article>
            ))}
          </div>
        </>
      )}
      {form && (
        <dialog
          ref={dialog}
          aria-labelledby="ops-title"
          onCancel={(e) => {
            e.preventDefault()
            if (!busy) open(undefined)
          }}
        >
          <form onSubmit={save}>
            <div className="mes-row">
              <h2 id="ops-title">{titles[a!]}</h2>
              <button
                type="button"
                aria-label="Kapat"
                disabled={busy}
                onClick={() => open(undefined)}
              >
                <X />
              </button>
            </div>
            {a === 'employee' || a === 'customer' ? (
              <>
                {input('code', 'Kod', 'text', r?.code, 48)}
                {input(
                  'name',
                  a === 'employee' ? 'Ad soyad' : 'Müşteri adı',
                  'text',
                  r?.name,
                )}
                {input(
                  'detail',
                  a === 'employee' ? 'Görev / bölüm' : 'Yetkili / iletişim',
                  'text',
                  r?.detail,
                  160,
                  false,
                )}
                <label className="buy-active">
                  <input
                    type="checkbox"
                    name="active"
                    defaultChecked={r?.active ?? true}
                  />
                  Aktif
                </label>
              </>
            ) : a === 'shipment' ? (
              <>
                {cardSelect('customer', customers)}
                {doc}
                {day}
                <label>
                  Onaylı mamul
                  <select
                    required
                    value={sku}
                    onChange={(e) => pick(e.target.value)}
                  >
                    <option value="">Lot seçin</option>
                    {approved.map((x) => (
                      <option key={key(x)} value={key(x)}>
                        {x.material} · {x.lot} · {x.depot} · {fmt(x.kg)} kg
                      </option>
                    ))}
                  </select>
                </label>
                {chosen && (
                  <p>
                    {chosen.material} · {chosen.lot} · {chosen.depot} ·{' '}
                    {fmt(chosen.kg)} kg
                  </p>
                )}
                {amount('kg', 'Sevk (kg)', '0.001', chosen?.kg)}
                {amount('price', 'Net fiyat (TL/kg)', '0.0001')}
                <p>
                  Stok hemen azalır. Ayrıca elle çıkış yapmayın. Her belge ve
                  lot için tek kayıt girin.
                </p>
              </>
            ) : a === 'quality' ? (
              <>
                <p>
                  {r?.material} · {r?.lot} · Tüm depolarda bu lot için geçerli
                </p>
                {input('test', 'Kontrol / ölçüt')}
                {input('result', 'Ölçüm, birim ve açıklama', 'text', '', 240)}
                {input('inspector', 'Kontrol eden')}
                <label>
                  Karar
                  <select required name="verdict" defaultValue="">
                    <option value="">Seçin</option>
                    <option value="hold">Beklet</option>
                    <option value="reject">Ret</option>
                    <option value="pass">Uygun</option>
                  </select>
                </label>
              </>
            ) : a === 'shift' ? (
              <>
                {cardSelect('employee', staff)}
                {input('shift', 'Vardiya adı', 'text', 'A', 40)}
                {input('station', 'Fırın / görev yeri')}
                {day}
                <div className="mes-pair">
                  {input('start', 'Başlangıç', 'time', '08:00')}
                  {input('end', 'Bitiş', 'time', '16:00')}
                </div>
                <p>Bitiş saati daha erkense vardiya ertesi gün biter.</p>
              </>
            ) : a === 'cancel' ? (
              <>
                <p>
                  {r?.name} · {r?.day}
                </p>
                {input('reason', 'İptal nedeni', 'text', '', 240)}
              </>
            ) : a === 'expense' ? (
              <>
                {doc}
                {day}
                <label>
                  Gider türü
                  <select name="category">
                    {['Enerji', 'İşçilik', 'Nakliye', 'Bakım', 'Diğer'].map(
                      (k) => (
                        <option key={k}>{k}</option>
                      ),
                    )}
                  </select>
                </label>
                {amount('amount', 'Tutar (TL)', '0.01')}
                {input('note', 'Açıklama', 'text', '', 240)}
              </>
            ) : a === 'maintenance' ? (
              <>
                {doc}
                {day}
                {input('station', 'Ekipman')}
                {input('owner', 'Sorumlu')}
                {input('note', 'Planlanan işlem', 'text', '', 240)}
              </>
            ) : (
              <>
                <p>
                  {r?.station} · {r?.document}
                </p>
                {input('result', 'Yapılan işlem', 'text', '', 240)}
              </>
            )}
            {problem && <p role="alert">{problem}</p>}
            <button className="mes-go" disabled={busy}>
              {busy
                ? 'Kaydediliyor…'
                : a === 'shipment'
                  ? 'Sevk et ve stoktan düş'
                  : 'Kaydet'}
            </button>
          </form>
        </dialog>
      )}
    </section>
  )
}
