import React, { useState, useEffect, useRef } from 'react'
import {
  Warehouse,
  ArrowLeftRight,
  PackagePlus,
  PackageMinus,
  RefreshCw,
  X,
  Boxes,
  History,
  Flame,
} from 'lucide-react'
import './stock.css'
type Row = {
  depot: string
  kind: 'raw' | 'finished'
  material: string
  lot: string
  kg: string
  value?: string
  price?: string
}
type Event = {
  customer?: string
  supplier_name?: string
  document?: string
  received?: string
  price?: string
  action: string
  at: string
  number?: string
  batch?: string
  depot: string
  lines: Row[]
  scrap?: string
  loss?: string
  reason?: string
  note?: string
}
type Data = {
  items: Row[]
  write: boolean
  depots: string[]
  history: Event[]
  loss: string | null
  scrap: string
}
type Scope = { tenant: string; factory: string; token: string }
const fmt = (v: string | number) =>
  Number(v).toLocaleString('tr-TR', { maximumFractionDigits: 3 })
const tl = (v: string | number) =>
  Number(v).toLocaleString('tr-TR', { style: 'currency', currency: 'TRY' })
const names: Record<string, string> = {
  shipment: 'Müşteri sevkiyatı',
  delivery: 'Satın alma teslimatı',
  receive: 'Hammadde girişi',
  warehouse: 'Yeni depo',
  transfer: 'Depolar arası transfer',
  issue: 'Stok çıkışı',
  production: 'MES üretimi',
}
const sku = (i: Row) => JSON.stringify([i.depot, i.kind, i.material, i.lot])
const label = (i: Row) =>
  i.depot + ' · ' + i.material + ' / ' + i.lot + ' · ' + fmt(i.kg) + ' kg'
function useStock(p: Scope, poll: boolean) {
  const [data, set] = useState<Data>(),
    [error, fail] = useState(false),
    [version, reload] = useState(0)
  const url = '/api/stock/' + p.tenant + '/' + p.factory
  useEffect(() => {
    let active = true
    async function read() {
      try {
        const r = await fetch(url, {
          headers: { Authorization: 'Bearer ' + p.token },
          cache: 'no-store',
        })
        if (!r.ok) throw Error()
        const d = await r.json()
        if (active) {
          set(d)
          fail(false)
        }
      } catch {
        if (active) {
          set(undefined)
          fail(true)
        }
      }
    }
    void read()
    const t = poll
      ? setInterval(() => {
          if (!document.hidden) void read()
        }, 30000)
      : undefined
    return () => {
      active = false
      clearInterval(t)
    }
  }, [url, p.token, version, poll])
  return { data, error, url, refresh: () => reload((v) => v + 1) }
}
export function PickMaterial(p: Scope) {
  const { data, error } = useStock(p, false)
  const [choice, choose] = useState('')
  const raw = data?.items.filter((i) => i.kind === 'raw') || []
  const row = raw.find((i) => sku(i) === choice)
  return (
    <>
      <label>
        Kaynak depo · Hammadde / Lot
        <select
          required
          value={choice}
          onChange={(e) => choose(e.target.value)}
        >
          <option value="">
            {error ? 'Stok alınamadı' : data ? 'Lot seçin' : 'Stok alınıyor…'}
          </option>
          {raw.map((i) => (
            <option key={sku(i)} value={sku(i)}>
              {label(i)}
            </option>
          ))}
        </select>
      </label>
      {data && !raw.length && (
        <p role="alert">
          Kullanılabilir hammadde yok. Stok sekmesinden önce hammadde girişi
          yapılmalı.
        </p>
      )}
      {row && (
        <>
          <input type="hidden" name="depot" value={row.depot} />
          <input type="hidden" name="material" value={row.material} />
          <input type="hidden" name="lot" value={row.lot} />
          <p>
            Mevcut {fmt(row.kg)} kg {row.price && ' · ' + tl(row.price) + '/kg'}
          </p>
        </>
      )}
      <label>
        Mamulün gireceği depo
        <select
          name="destination"
          required
          defaultValue="Mamul"
          key={data ? 'loaded' : 'waiting'}
        >
          {data?.depots.map((d) => <option key={d}>{d}</option>)}
        </select>
      </label>
    </>
  )
}
export default function Stock(p: Scope) {
  const [tab, setTab] = useState('items'),
    [depot, filter] = useState(''),
    [q, search] = useState(''),
    [kind, group] = useState('')
  const [form, open] = useState<{ action: string; id: string; data: Data }>()
  const [busy, wait] = useState(false),
    [notice, note] = useState(''),
    [problem, report] = useState('')
  const ref = useRef<HTMLDialogElement>(null)
  const { data, error, url, refresh } = useStock(p, true)
  useEffect(() => {
    if (form) ref.current?.showModal()
  }, [form])
  const act = form?.action
  function close() {
    open(undefined)
    report('')
  }
  async function save(e: React.FormEvent<HTMLFormElement>) {
    e.preventDefault()
    if (!form || busy) return
    const v = Object.fromEntries(new FormData(e.currentTarget)) as Record<
      string,
      string
    >
    if (v.sku) {
      const [depot, kind, material, lot] = JSON.parse(v.sku)
      Object.assign(v, { depot, kind, material, lot })
      delete v.sku
    }
    wait(true)
    report('')
    try {
      const res = await fetch(url, {
        method: 'POST',
        headers: {
          Authorization: 'Bearer ' + p.token,
          'Content-Type': 'application/json',
        },
        body: JSON.stringify({ ...v, action: act, request_id: form.id }),
      })
      if (!res.ok) {
        const r = await res.json().catch(() => ({}))
        report(
          typeof r.detail === 'string' ? r.detail : 'Değerleri kontrol edin.',
        )
        return
      }
      note(names[form.action] + ' kaydedildi.')
      close()
      filter('')
      group('')
      search('')
      setTab(form.action === 'warehouse' ? 'depots' : 'items')
      refresh()
    } catch {
      report('Onay alınamadı. Aynı işlemi tekrar gönderebilirsiniz.')
    } finally {
      wait(false)
    }
  }
  if (!data && !form)
    return (
      <p>
        {error ? 'Stok okunamadı.' : 'Depolar yükleniyor…'}
        {error && <button onClick={refresh}>Tekrar dene</button>}
      </p>
    )
  const d = data || form!.data
  const items = d.items.filter((i) => !depot || i.depot === depot)
  const match = (s: string) =>
    s.toLocaleLowerCase('tr').includes(q.trim().toLocaleLowerCase('tr'))
  const shown = items.filter(
    (i) => (!kind || kind === i.kind) && match(label(i)),
  )
  const total = (k: string) =>
    fmt(items.filter((i) => i.kind === k).reduce((a, i) => a + Number(i.kg), 0))
  const movements = d.history.filter(
    (h) =>
      (tab !== 'loss' || Number(h.scrap) > 0) &&
      (!depot || h.lines.some((i) => i.depot === depot) || h.depot === depot) &&
      match(
        [
          names[h.action],
          h.number,
          h.document,
          h.customer,
          h.supplier_name,
          h.reason,
          h.note,
          ...h.lines.map(label),
        ].join(' '),
      ),
  )
  return (
    <div className="stock">
      <div className="mes-row">
        <p>
          {d.write ? 'Depo yönetimi' : 'Salt okunur'} · {d.depots.length} depo
        </p>
        <button onClick={refresh} aria-label="Stokları yenile">
          <RefreshCw size={17} />
        </button>
      </div>
      {d.write && (
        <div className="st-actions">
          {(
            [
              ['receive', 'Giriş', PackagePlus],
              ['transfer', 'Transfer', ArrowLeftRight],
              ['issue', 'Çıkış', PackageMinus],
              ['warehouse', 'Yeni depo', Warehouse],
            ] as const
          ).map(([a, l, I]) => (
            <button
              key={a}
              className={a === 'receive' ? 'mes-go' : ''}
              disabled={!d.items.length && ['issue', 'transfer'].includes(a)}
              onClick={() => {
                note('')
                open({ action: a, id: crypto.randomUUID(), data: d })
              }}
            >
              <I size={18} />
              {l}
            </button>
          ))}
        </div>
      )}
      {notice && (
        <p role="status" className="mes-ok">
          {notice}
        </p>
      )}
      <div className="mes-nums">
        <div>
          <span>Hammadde · {depot || 'Tüm depolar'}</span>
          <b>{total('raw')} kg</b>
        </div>
        <div>
          <span>Mamul · {depot || 'Tüm depolar'}</span>
          <b>{total('finished')} kg</b>
        </div>
        <div>
          <span>Toplam fire · Fabrika</span>
          <b>{fmt(d.scrap)} kg</b>
        </div>
        <div>
          <span>{d.write ? 'Fire maliyeti · Fabrika' : 'Stok kalemi'}</span>
          <b>{d.write ? tl(d.loss || 0) : items.length}</b>
        </div>
      </div>
      <div className="mes-tabs">
        {(
          [
            ['items', 'Stoklar', Boxes],
            ['depots', 'Depolar', Warehouse],
            ['history', 'Hareketler', History],
            ['loss', 'Fire', Flame],
          ] as const
        ).map(([a, l, I]) => (
          <button
            key={a}
            aria-pressed={tab === a}
            onClick={() => {
              setTab(a)
              filter('')
              search('')
              group('')
            }}
          >
            <I size={16} />
            {l}
          </button>
        ))}
      </div>
      {tab !== 'depots' && (
        <div className="mes-filters">
          <label>
            Depo
            <select value={depot} onChange={(e) => filter(e.target.value)}>
              <option value="">Tümü</option>
              {d.depots.map((v) => (
                <option key={v}>{v}</option>
              ))}
            </select>
          </label>
          {tab === 'items' && (
            <label>
              Tür
              <select value={kind} onChange={(e) => group(e.target.value)}>
                <option value="">Tümü</option>
                <option value="raw">Hammadde</option>
                <option value="finished">Mamul</option>
              </select>
            </label>
          )}
          <label>
            Ara
            <input
              type="search"
              value={q}
              onChange={(e) => search(e.target.value)}
              placeholder="Ürün, lot, emir…"
            />
          </label>
        </div>
      )}
      {tab === 'items' ? (
        <>
          <div className="mes-grid">
            {shown.map((i) => (
              <article key={sku(i)} className="mg-box">
                <div className="mes-row">
                  <span className="mes-badge">
                    {i.kind === 'raw' ? 'Hammadde' : 'Mamul'}
                  </span>
                  <strong>{fmt(i.kg)} kg</strong>
                </div>
                <h2>{i.material}</h2>
                <p>
                  {i.depot} · Lot {i.lot}
                </p>
                {d.write && (
                  <b>
                    {tl(i.value || 0)} · {tl(i.price || 0)}/kg
                  </b>
                )}
              </article>
            ))}
          </div>
          {!shown.length && (
            <div className="mg-box mes-empty">
              <Boxes size={38} />
              <h2>{d.items.length ? 'Eşleşen stok yok' : 'Depolar boş'}</h2>
              <p>
                {d.write
                  ? 'Giriş ile hammadde, lot, kilogram ve alış fiyatını kaydedin.'
                  : 'Giriş yapıldığında stoklar burada görünür.'}
              </p>
            </div>
          )}
        </>
      ) : tab === 'depots' ? (
        <div className="mes-grid">
          {d.depots.map((v) => {
            const rows = d.items.filter((i) => i.depot === v)
            return (
              <button
                key={v}
                className="mg-box"
                onClick={() => {
                  filter(v)
                  setTab('items')
                }}
              >
                <Warehouse />
                <strong>{v}</strong>
                <span>
                  {rows.length} kalem ·{' '}
                  {fmt(rows.reduce((s, r) => s + Number(r.kg), 0))} kg
                </span>
                {d.write && (
                  <b>{tl(rows.reduce((s, r) => s + Number(r.value), 0))}</b>
                )}
              </button>
            )
          })}
        </div>
      ) : (
        <>
          <p>Son 200 hareket içinde · Türkiye saati</p>
          {movements.map((h, k) => (
            <article className="mg-box mes-report" key={k}>
              <div className="mes-row">
                <b>
                  {names[h.action]} {h.number || ''}
                </b>
                <small>
                  {new Date(h.at).toLocaleString('tr-TR', {
                    timeZone: 'Europe/Istanbul',
                  })}
                </small>
              </div>
              {h.action === 'warehouse' && h.depot}
              {h.lines.map((i, n) => (
                <div className="mes-line" key={n}>
                  <span>
                    {i.depot} · {i.material} / {i.lot}
                  </span>
                  <strong>
                    {Number(i.kg) > 0 ? '+' : ''}
                    {fmt(i.kg)} kg
                  </strong>
                  {d.write && <span>{tl(i.value || 0)}</span>}
                </div>
              ))}
              {(h.customer || h.supplier_name) && (
                <p>
                  {h.customer || h.supplier_name} ·{' '}
                  {h.received?.split('-').reverse().join('.')} · Belge{' '}
                  {h.document} ·{' '}
                  {Number(h.price).toLocaleString('tr-TR', {
                    maximumFractionDigits: 4,
                  })}{' '}
                  TL/kg
                </p>
              )}
              {h.note && <p>{h.note}</p>}
              {h.scrap && (
                <p>
                  Fire {fmt(h.scrap)} kg · {h.reason} {h.loss && tl(h.loss)}
                </p>
              )}
            </article>
          ))}
          {!movements.length && <p>Kayıt bulunamadı.</p>}
        </>
      )}
      <p>
        MES parti kaydında hammadde düşülür ve net ürün mamul olarak eklenir.
        Fire maliyeti, kullanılan lotun o depodaki ağırlıklı ortalama malzeme
        fiyatına göre hesaplanır.
      </p>
      <a href="#mes">Üretime git ↗</a>{' '}
      {d.write && (
        <a style={{ marginLeft: 16 }} href="#purchases">
          Satın alma ↗
        </a>
      )}
      {form && (
        <dialog
          ref={ref}
          onCancel={(e) => {
            e.preventDefault()
            if (!busy) close()
          }}
          aria-labelledby="stock-title"
        >
          <form onSubmit={save}>
            <div className="mes-row">
              <h2 id="stock-title">{names[form.action]}</h2>
              <button
                type="button"
                aria-label="Kapat"
                disabled={busy}
                onClick={close}
              >
                <X size={18} />
              </button>
            </div>
            {act === 'warehouse' ? (
              <label>
                Depo adı
                <input name="depot" required maxLength={60} />
              </label>
            ) : (
              <>
                {act === 'receive' ? (
                  <>
                    <p>
                      Satın alma teslimatları zaten stoğa işlenir. Buradan
                      ikinci kez girmeyin.
                    </p>
                    <label>
                      Depo
                      <select name="depot" defaultValue={depot || 'Hammadde'}>
                        {form.data.depots.map((x) => (
                          <option key={x}>{x}</option>
                        ))}
                      </select>
                    </label>
                    <label>
                      Hammadde adı
                      <input name="material" required maxLength={80} />
                    </label>
                    <label>
                      Lot numarası
                      <input name="lot" required maxLength={60} />
                    </label>
                    <label>
                      Birim alış fiyatı (TL/kg)
                      <input
                        name="price"
                        type="number"
                        inputMode="decimal"
                        required
                        min="0.0001"
                        step="0.0001"
                      />
                    </label>
                  </>
                ) : (
                  <label>
                    Kaynak depo · Ürün / Lot
                    <select required name="sku" defaultValue="">
                      <option value="">Stok seçin</option>
                      {form.data.items.map((i) => (
                        <option key={sku(i)} value={sku(i)}>
                          {label(i)}
                        </option>
                      ))}
                    </select>
                  </label>
                )}
                {act === 'transfer' && (
                  <label>
                    Hedef depo
                    <select name="destination" defaultValue="" required>
                      <option value="">Depo seçin</option>
                      {form.data.depots.map((x) => (
                        <option key={x}>{x}</option>
                      ))}
                    </select>
                  </label>
                )}
                <label>
                  Miktar (kg)
                  <input
                    type="number"
                    inputMode="decimal"
                    required
                    name="kg"
                    min="0.001"
                    step="0.001"
                  />
                </label>
                <label>
                  Açıklama {act !== 'issue' && '(isteğe bağlı)'}
                  <input
                    name="note"
                    maxLength={120}
                    required={act === 'issue'}
                  />
                </label>
              </>
            )}
            {problem && <p role="alert">{problem}</p>}
            <button className="mes-go" disabled={busy}>
              {busy ? 'Kaydediliyor…' : 'Kaydet'}
            </button>
          </form>
        </dialog>
      )}
    </div>
  )
}
