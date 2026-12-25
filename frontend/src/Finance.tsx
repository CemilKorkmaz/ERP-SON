import React, { useEffect, useState } from 'react'
import { Printer, RefreshCw } from 'lucide-react'
import './finance.css'
type RecordRow = {
  name: string
  employee?: string
  source?: string
  sale?: boolean
  day: string
  material: string
  document: string
  lot: string
  kg: string
  price: string
  number: string
  rate: number
  net: string
  vat: string
  total: string
  [key: string]: string | number | boolean | undefined
}
type Entry = { account: string; label?: string; credit: string; debit: string }
type Data = {
  staff: {
    code: string
    name: string
    last?: string
    prior?: string
    minutes: number
  }[]
  pending: RecordRow[]
  records: RecordRow[]
  entries: Entry[]
  trial: Entry[]
  taxes: Record<string, string>
}
const money = (x: unknown) =>
  Number(x).toLocaleString('tr-TR', { style: 'currency', currency: 'TRY' })
const fields: Record<string, string> = {
  gross: 'Brüt ücret',
  prior: 'Önceki matrah',
  sgk: 'SGK işçi',
  unemployment: 'İşsizlik işçi',
  base: 'Aylık matrah',
  cumulative: 'Kümülatif matrah',
  tax: 'Gelir vergisi',
  stamp: 'Damga vergisi',
  net: 'Net ücret',
  employer: 'İşveren primleri',
  cost: 'İşveren maliyeti',
}
const taxes: Record<string, string> = {
  output: 'Hesaplanan KDV',
  input: 'İndirilecek KDV',
  difference: 'KDV farkı',
  tax: 'Ücret gelir vergisi',
  stamp: 'Ücret damga vergisi',
  net_pay: 'Net ücretler',
  cost: 'İşveren maliyeti',
}
const tabs = ['Bordro', 'E-fatura', 'Muhasebe', 'Vergi']
function values(
  labels: Record<string, string>,
  row: RecordRow | Data['taxes'],
) {
  return Object.entries(labels).map(([k, v]) => (
    <div key={k} className="fin-line">
      <span>{v}</span>
      <b>{money(row[k])}</b>
    </div>
  ))
}
function Document({ row, month }: { row: RecordRow; month: string }) {
  return (
    <article className="mg-box fin-paper">
      <small>TEST · RESMÎ BELGE DEĞİLDİR · {month}</small>
      <h2>
        {row.employee
          ? 'Ücret pusulası'
          : row.sale
            ? 'E-fatura taslağı'
            : 'Alış belgesi'}{' '}
        · {row.name}
      </h2>
      {row.employee ? (
        <>
          <p>Personel {row.employee}</p>
          {values(fields, row)}
        </>
      ) : (
        <>
          <p>{row.number}</p>
          <p>
            {row.sale ? 'Sanal fabrika → Müşteri' : 'Tedarikçi → Sanal fabrika'}{' '}
            · {row.day} · Belge {row.document}
          </p>
          <h3>
            {row.material} · Lot {row.lot}
          </h3>
          <p>
            {row.kg} kg × {row.price} TL/kg
          </p>
          {values(
            { net: 'Matrah', vat: 'KDV %' + row.rate, total: 'Genel toplam' },
            row,
          )}
        </>
      )}
      <button
        type="button"
        onClick={(e) => {
          const el = e.currentTarget.closest('article')!
          el.classList.add('print-fin')
          try {
            window.print()
          } finally {
            el.classList.remove('print-fin')
          }
        }}
      >
        <Printer size={16} />
        Yazdır / PDF
      </button>
    </article>
  )
}
export default function Finance({
  tenant,
  factory,
  token,
}: {
  tenant: string
  factory: string
  token: string
}) {
  const [month, period] = useState(
      '2026-' + new Date(Date.now() + 10800000).toISOString().slice(5, 7),
    ),
    [tab, show] = useState(0),
    [data, set] = useState<Data>(),
    [err, fail] = useState(''),
    [rev, reload] = useState(0),
    [person, choose] = useState(''),
    [busy, wait] = useState(false),
    [draft, preview] = useState<{ body: string; row: RecordRow }>(),
    [msg, note] = useState('')
  const url = '/api/finance/' + tenant + '/' + factory
  useEffect(() => {
    let active = true
    fetch(url + '?month=' + month, {
      headers: { Authorization: 'Bearer ' + token },
      cache: 'no-store',
    })
      .then(async (r) => {
        if (!r.ok)
          throw Error(
            r.status === 403
              ? 'Bu bölüm şirket yöneticisine açıktır.'
              : 'Veriler alınamadı.',
          )
        const info = await r.json()
        if (active) {
          set(info)
          fail('')
        }
      })
      .catch((e) => {
        if (active) {
          set(undefined)
          fail(e.message)
        }
      })
    return () => {
      active = false
    }
  }, [url, month, token, rev])
  const selected = data?.staff.find((x) => x.code === person)
  function reset() {
    preview(undefined)
    note('')
    fail('')
    choose('')
  }
  function refresh() {
    set(undefined)
    reset()
    reload((v) => v + 1)
  }
  async function submit(body: string, save = false) {
    if (busy) return
    wait(true)
    fail('')
    note('')
    try {
      const r = await fetch(url + '?preview=' + !save, {
        method: 'POST',
        body,
        headers: {
          Authorization: 'Bearer ' + token,
          'Content-Type': 'application/json',
        },
      })
      const row = await r.json()
      if (!r.ok) {
        fail(
          typeof row.detail === 'string'
            ? row.detail
            : 'Tutarları ve seçilen dönemi kontrol edin.',
        )
        return
      }
      if (save) {
        refresh()
        note('Test kaydı oluşturuldu. Harici gönderim yapılmadı.')
      } else preview({ body, row })
    } catch {
      fail('Sonuç doğrulanamadı. Aynı işlemi tekrar deneyin.')
    } finally {
      wait(false)
    }
  }
  function calculate(e: React.FormEvent<HTMLFormElement>) {
    e.preventDefault()
    const fields = Object.fromEntries(new FormData(e.currentTarget))
    void submit(
      JSON.stringify({
        ...fields,
        month,
        action: tab ? 'invoice' : 'payroll',
        ...(tab ? { vat: Number(fields.vat) } : {}),
        request_id: crypto.randomUUID(),
      }),
    )
  }
  const records =
    data?.records.filter((x) => Boolean(x.employee) === (tab === 0)) || []
  const entries = (list: Entry[]) =>
    list.map((x, i) => (
      <div className="fin-entry" key={i}>
        <b>{x.account}</b> {x.label}
        <div className="fin-line">
          <span>Borç {money(x.debit)}</span>
          <span>Alacak {money(x.credit)}</span>
        </div>
      </div>
    ))
  return (
    <section className="buy fin">
      <div className="mes-row">
        <label>
          Dönem
          <select
            disabled={busy}
            value={month}
            onChange={(e) => {
              period(e.target.value)
              refresh()
            }}
          >
            {Array.from(
              { length: 12 },
              (_, i) => '2026-' + String(i + 1).padStart(2, '0'),
            ).map((m) => (
              <option key={m}>{m}</option>
            ))}
          </select>
        </label>
        <button disabled={busy} onClick={refresh}>
          <RefreshCw size={16} />
          Yenile
        </button>
      </div>
      <p>Yalnızca test · GİB bağlantısı, fatura gönderimi ve ödeme yok.</p>
      <div className="mes-tabs">
        {tabs.map((x, i) => (
          <button
            key={i}
            disabled={busy}
            aria-pressed={tab === i}
            onClick={() => {
              show(i)
              reset()
            }}
          >
            {x}
          </button>
        ))}
      </div>
      {err && <p role="alert">{err}</p>}
      {msg && <p className="mes-ok">{msg}</p>}
      {!data ? (
        !err && <p>Yükleniyor…</p>
      ) : tab < 2 ? (
        <div key={tab + month}>
          {draft ? (
            <>
              <Document row={draft.row} month={month} />
              <p>
                Önizleme · Kaydettiğiniz test işlemi muhasebeye yansır. Aynı
                dönemi veya hareketi tekrar kaydedemezsiniz.
              </p>
              <div className="mes-actions">
                <button disabled={busy} onClick={() => preview(undefined)}>
                  Vazgeç
                </button>
                <button
                  disabled={busy}
                  className="mes-go"
                  onClick={() => submit(draft.body, true)}
                >
                  Teste kaydet
                </button>
              </div>
            </>
          ) : (
            <form className="mg-box" onSubmit={calculate}>
              {tab === 0 ? (
                <>
                  <h2>Aylık ücret</h2>
                  <p>
                    Tam ay, standart 4/a, teşviksiz, tek işveren ve asgari ücret
                    istisnası. Fazla mesai otomatik eklenmez. Bordroyu giderlere
                    tekrar girmeyin.
                  </p>
                  {!data.staff.length ? (
                    <a href="#staff">Önce personel ekleyin ↗</a>
                  ) : (
                    <>
                      <label>
                        Personel
                        <select
                          required
                          value={person}
                          name="employee"
                          onChange={(e) => choose(e.target.value)}
                        >
                          <option value="">Seçin</option>
                          {data.staff.map((x) => (
                            <option key={x.code} value={x.code}>
                              {x.code} · {x.name}
                            </option>
                          ))}
                        </select>
                      </label>
                      {selected && (
                        <small>
                          Planlanan {Number((selected.minutes / 60).toFixed(2))}{' '}
                          saat · Son bordro {selected.last || 'yok'}
                        </small>
                      )}
                      <label>
                        Brüt ücret (TL)
                        <input
                          name="gross"
                          type="number"
                          inputMode="decimal"
                          min="33030"
                          step="0.01"
                          required
                          defaultValue="33030"
                          key={'gross' + person}
                        />
                      </label>
                      <label>
                        Önceki kümülatif matrah (TL)
                        <input
                          key={person}
                          type="number"
                          name="prior"
                          min="0"
                          step="0.01"
                          inputMode="decimal"
                          required
                          readOnly={!!selected?.last || month === '2026-01'}
                          defaultValue={
                            selected?.prior ?? (month === '2026-01' ? '0' : '')
                          }
                        />
                      </label>
                      <button className="mes-go" disabled={busy}>
                        Bordroyu hesapla
                      </button>
                    </>
                  )}
                </>
              ) : (
                <>
                  <h2>Satış taslağı ve alış KDV’si</h2>
                  <p>
                    Her teslimat veya sevkiyat için tek test belgesi. Tarih,
                    miktar ve net fiyat ilgili hareketten gelir.
                  </p>
                  {!data.pending.length ? (
                    <p>
                      Bu ay işlenmemiş hareket yok. <a href="#sales">Satış</a> ·{' '}
                      <a href="#purchases">Alım</a>
                    </p>
                  ) : (
                    <>
                      <label>
                        Hareket
                        <select name="source" required defaultValue="">
                          <option value="">Seçin</option>
                          {data.pending.map((x) => (
                            <option key={x.source} value={x.source}>
                              {x.sale ? 'Satış' : 'Alış'} · {x.document} ·{' '}
                              {x.name} · {x.lot} · {money(x.net)}
                            </option>
                          ))}
                        </select>
                      </label>
                      <label>
                        KDV oranı
                        <select required name="vat" defaultValue="">
                          <option value="">Seçin</option>
                          {[1, 10, 20].map((k) => (
                            <option key={k} value={k}>
                              %{k}
                            </option>
                          ))}
                        </select>
                      </label>
                      <button className="mes-go" disabled={busy}>
                        Belgeyi önizle
                      </button>
                    </>
                  )}
                </>
              )}
            </form>
          )}
          <h2>Kaydedilenler · {records.length}</h2>
          <div className="mes-grid">
            {records.map((x) => (
              <Document row={x} key={x.source || x.employee} month={month} />
            ))}
          </div>
        </div>
      ) : tab === 2 ? (
        <>
          <p>
            Dönem hareketleri · Açılış bakiyeleri hariç. Satış ve alış tutarları
            belge kaydında, üretim ve sevk maliyetleri hareket tarihinde
            işlenir. Manuel stok düzeltmeleri dahil değildir.
          </p>
          <div className="mg-box">
            <h2>Mizan</h2>
            {entries(data.trial)}
            <b>
              Borç {money(data.trial.reduce((s, x) => s + Number(x.debit), 0))}{' '}
              · Alacak{' '}
              {money(data.trial.reduce((s, x) => s + Number(x.credit), 0))}
            </b>
          </div>
          <details className="mg-box">
            <summary>Yevmiye satırları · {data.entries.length}</summary>
            {entries(data.entries)}
          </details>
        </>
      ) : (
        <div className="mg-box">
          <h2>Vergi özeti</h2>
          {values(taxes, data.taxes)}
          <p>İşlenmemiş hareket · {data.pending.length}</p>
          <p>
            Negatif KDV farkı alış KDV’sinin yüksek olduğunu gösterir. Önceki
            dönem devri, tevkifat, istisna, gider KDV’si ve kurumlar vergisi
            kapsam dışıdır. Beyanname değildir.
          </p>
        </div>
      )}
    </section>
  )
}
