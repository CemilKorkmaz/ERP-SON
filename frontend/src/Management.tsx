import { Mark, Appearance, Ring } from './Design'
import { Ellipsis, X } from 'lucide-react'
import Mes from './Mes'
import React, { useEffect, useState } from 'react'
import {
  Activity,
  ArrowUpRight,
  Bell,
  Building2,
  ChevronRight,
  Factory,
  Flame,
  LayoutGrid,
  LogOut,
  Radio,
  RefreshCw,
  Search,
  ShieldCheck,
  UsersRound,
  Warehouse,
  ShoppingCart,
  Truck,
  BadgeCheck,
  Wrench,
  ChartNoAxesCombined,
  ClipboardList,
} from 'lucide-react'
import './management.css'

type Unit = {
  source: string
  machine_name?: string
  machine_id: string
  tenant_id?: string
  factory_id: string
  timestamp: string
  quality: string
  values: Record<string, unknown>
}
type Plan = { role: string; factories: string[] }
type Person = Plan & {
  id: string
  name: string
  email: string
  status: string
  editable: boolean
  draft: Plan | null
}
type Facility = { id: string; name: string; active: boolean }
type Directory = {
  admin: boolean
  me: string
  company: string
  people: Person[]
  factories: Facility[]
  roles: string[]
}
type Props = {
  token: string
  monitor?: (tenant: string) => React.ReactNode
  page: string
  machines: Unit[]
  alarms: any[]
  available: boolean
  online: boolean
  stream: boolean
  fresh: (m: Unit) => boolean
  exit: () => void
  open: (factory: string, machine?: string) => void
}
const labels: Record<string, string> = {
  tenant_admin: 'Şirket yöneticisi',
  company_admin: 'Şirket yöneticisi',
  owner: 'Şirket sahibi',
  viewer: 'İzleyici',
  operator: 'Operatör',
  maintenance: 'Bakım',
  automation_engineer: 'Otomasyon mühendisi',
  production_manager: 'Üretim sorumlusu',
  factory_manager: 'Fabrika yöneticisi',
}
const statuses: Record<string, string> = {
  active: 'Aktif',
  invited: 'Davet edildi',
  inactive: 'Pasif',
  suspended: 'Askıda',
}
const extra = [
  [
    'finance',
    'Finans',
    ChartNoAxesCombined,
    'Bordro, muhasebe, e-fatura ve vergi',
  ],
  ['sales', 'Satış ve müşteriler', Truck, 'Müşteri, fiyat ve sevkiyat'],
  ['quality', 'Kalite kontrol', BadgeCheck, 'Parti onayı, bekletme ve ret'],
  ['staff', 'Personel ve vardiya', UsersRound, 'Ekip, görev ve çalışma planı'],
  [
    'reports',
    'Maliyet ve raporlar',
    ChartNoAxesCombined,
    'Satış, gider, üretim ve fire',
  ],
  ['maintenance', 'Bakım', Wrench, 'Ekipman ve iş takibi'],
] as const
const nav = [
  ['home', 'Ana panel', LayoutGrid],
  ['overview', 'Operasyon', Activity],
  ['mes', 'Üretim', ClipboardList],
  ['stock', 'Stok', Warehouse],
  ['purchases', 'Satın alma', ShoppingCart],
  ...extra,
  ['facilities', 'Fabrikalar', Building2],
  ['access', 'Yetkiler', ShieldCheck],
] as const
const mobile = nav.filter(
  ([k]) =>
    ![
      'finance',
      'quality',
      'staff',
      'maintenance',
      'facilities',
      'access',
    ].includes(k),
)
const compact: Record<string, string> = {
  sales: 'Satış',
  reports: 'Rapor',
  home: 'Ana',
  overview: 'İzleme',
  mes: 'Üretim',
  stock: 'Stok',
  purchases: 'Alım',
  facilities: 'Tesis',
  access: 'Yetki',
}
const clock = (s: string) =>
  new Date(s).toLocaleTimeString('tr-TR', { timeZone: 'Europe/Istanbul' })
const role = (code: string) => labels[code] || code
export function OperationNav() {
  return (
    <nav className="mg-bottom op-bottom">
      {mobile.map(([k, , I]) => (
        <a
          key={k}
          href={'#' + k}
          aria-current={k === 'overview' ? 'page' : undefined}
        >
          <I size={19} />
          {compact[k]}
        </a>
      ))}
    </nav>
  )
}
function Brand() {
  return (
    <div className="mg-brand">
      <Mark />
      <strong>
        Forge<span>OS</span>
      </strong>
      <small>ERP</small>
    </div>
  )
}

export function Management(p: Props) {
  const drawer = React.useRef<HTMLDialogElement>(null)
  const [companies, setCompanies] = useState<{ id: string; name: string }[]>([])
  const [tenant, select] = useState('')
  const [data, set] = useState<Directory>()
  const [error, fail] = useState(false)
  const [rev, reload] = useState(0)
  useEffect(() => {
    let active = true
    const read = async (path: string) => {
      const res = await fetch(path, {
        headers: { Authorization: 'Bearer ' + p.token },
        cache: 'no-store',
      })
      if (!res.ok) throw Error()
      return res.json()
    }
    fail(false)
    set(undefined)
    void (async () => {
      const list = (await read('/api/tenants')).filter((t: any) => t.is_active)
      if (!active) return
      setCompanies(list)
      if (!list.length) throw Error()
      if (!list.some((t: any) => t.id === tenant)) {
        select(list[0].id)
        return
      }
      const result = await read('/api/management/' + tenant)
      if (active) set(result)
    })().catch(() => {
      if (active) fail(true)
    })
    return () => {
      active = false
    }
  }, [tenant, p.token, rev, p.page])
  const me = data?.people.find((x) => x.id === data.me)
  const units = p.machines
    .filter((m) => m.tenant_id === tenant)
    .sort(
      (a, b) =>
        Number(p.fresh(b)) - Number(p.fresh(a)) ||
        (a.machine_name || a.machine_id).localeCompare(
          b.machine_name || b.machine_id,
          'tr',
          { numeric: true },
        ),
    )
  const alerts = p.alarms.filter(
    (a) => a.tenant_id === tenant && a.status === 'active',
  )
  const fresh = units.filter(p.fresh)
  const module = extra.find(([key]) => key === p.page)
  const title = p.monitor
    ? (
        {
          overview: 'Operasyon',
          machines: 'Fırınlar',
          events: 'Alarmlar',
          gateways: 'Gateway',
        } as Record<string, string>
      )[p.page]
    : module
      ? module[1]
      : p.page === 'purchases'
        ? 'Satın alma ve tedarikçiler'
        : p.page === 'stock'
          ? 'Stok ve depo'
          : p.page === 'mes'
            ? 'Üretim yönetimi'
            : p.page === 'facilities'
              ? 'Fabrikalar'
              : p.page === 'access'
                ? data?.admin
                  ? 'Kullanıcılar ve yetkiler'
                  : 'Erişim bilgilerim'
                : 'Yönetim paneli'
  const link = (id: string, label: string, Icon: typeof Factory) => (
    <a
      key={id}
      href={'#' + id}
      aria-current={p.page === id ? 'page' : undefined}
    >
      <Icon size={19} />
      {label}
    </a>
  )
  return (
    <section className="mg">
      <aside>
        <Brand />
        <small>ÇALIŞMA ALANI</small>
        <nav>
          {nav.map(([k, l, I]) => (
            <React.Fragment key={k}>
              {k === 'purchases' && <small>İŞLETME</small>}
              {k === 'facilities' && <small>YÖNETİM</small>}
              {link(k, l, I)}
            </React.Fragment>
          ))}
        </nav>
        <small>İZLEME</small>
        <nav>
          {link('events', 'Alarmlar', Bell)}
          {link('gateways', 'Gateway', Radio)}
        </nav>
        <div className="mg-foot">
          <ShieldCheck size={19} /> Test ortamı
          <br />
          Sanal fabrikalar
        </div>
      </aside>
      <main>
        <header>
          <Brand />
          <div className="mg-company">
            <Building2 size={18} />
            {companies.length > 1 ? (
              <select
                aria-label="Şirket seç"
                value={tenant}
                onChange={(e) => {
                  set(undefined)
                  select(e.target.value)
                }}
              >
                {companies.map((c) => (
                  <option key={c.id} value={c.id}>
                    {c.name}
                  </option>
                ))}
              </select>
            ) : (
              data?.company || 'ForgeOS'
            )}
          </div>
          <span className="mg-role">{me ? role(me.role) : ''}</span>
          <Appearance />
          <button onClick={p.exit} aria-label="Çıkış yap" title="Çıkış yap">
            <LogOut size={19} />
          </button>
        </header>
        <div className="mg-wrap">
          <div className="mg-heading">
            <div>
              <small>
                <span className="env-dot" /> Test ortamı ·{' '}
                {new Date().toLocaleDateString('tr-TR', {
                  day: 'numeric',
                  month: 'long',
                  weekday: 'long',
                  timeZone: 'Europe/Istanbul',
                })}
              </small>
              <h1>{title}</h1>
            </div>
            <button
              aria-label="Yönetim bilgilerini yenile"
              onClick={() => reload(rev + 1)}
            >
              <RefreshCw size={17} />
            </button>
          </div>
          {error ? (
            <div className="mg-box">
              Yönetim bilgileri alınamadı.{' '}
              <a href="#overview">Operasyonu aç ↗</a>
            </div>
          ) : !data ? (
            <div role="status">Yetkiler kontrol ediliyor…</div>
          ) : p.monitor ? (
            p.monitor(tenant)
          ) : p.page === 'mes' ||
            p.page === 'stock' ||
            module ||
            p.page === 'purchases' ? (
            <Mes
              stock={p.page === 'stock'}
              module={module?.[0]}
              purchasing={p.page === 'purchases'}
              key={tenant}
              tenant={tenant}
              token={p.token}
              units={units}
              factories={data.factories}
            />
          ) : p.page === 'access' ? (
            <Access key={tenant} data={data} tenant={tenant} token={p.token} />
          ) : p.page === 'facilities' ? (
            <div className="mg-grid">
              {data.factories.map((f) => {
                const list = units.filter((m) => m.factory_id === f.id)
                return (
                  <button
                    className="mg-box mg-fac"
                    key={f.id}
                    disabled={!list.length}
                    onClick={() => p.open(f.id)}
                  >
                    <Building2 />
                    <h2>{f.name}</h2>
                    <p>
                      {f.active ? 'Aktif' : 'Pasif'} · {list.length} makine
                    </p>
                    {list.length ? (
                      <b>
                        {list.filter(p.fresh).length} güncel ölçüm · İzlemeye
                        git ↗
                      </b>
                    ) : (
                      'Ölçüm bulunamadı'
                    )}
                  </button>
                )
              })}
              {!data.factories.length && <p>Atanmış fabrika yok.</p>}
            </div>
          ) : (
            <>
              <div className="mg-stats">
                {(
                  [
                    [
                      'Fabrikalar',
                      data.factories.length,
                      'facilities',
                      Building2,
                    ],
                    [
                      'Güncel fırın',
                      fresh.length + ' / ' + units.length,
                      'machines',
                      Flame,
                    ],
                    [
                      'Aktif alarm',
                      p.available ? alerts.length : '—',
                      'events',
                      Bell,
                    ],
                    [
                      data.admin ? 'Kullanıcılar' : 'Yetkilerim',
                      data.admin
                        ? data.people.length
                        : me
                          ? role(me.role)
                          : '—',
                      'access',
                      UsersRound,
                    ],
                  ] as const
                ).map(([label, value, target, I]) => (
                  <a
                    key={target}
                    data-alert={
                      target === 'events' && p.available && alerts.length > 0
                    }
                    href={'#' + target}
                  >
                    <I size={20} />
                    <span>{label}</span>
                    <b>{value}</b>
                  </a>
                ))}
              </div>
              <div className="mg-title">
                <h2>Fırın sıcaklıkları</h2>
                <span className={p.stream ? 'mg-green' : ''}>
                  ●{' '}
                  {p.stream
                    ? 'Canlı bağlantı'
                    : p.online
                      ? 'Periyodik okuma'
                      : 'Bağlantı yok'}
                </span>
              </div>
              <div className="mg-grid">
                {units.map((m) => {
                  const good = p.fresh(m),
                    v = m.values?.temperature_actual
                  return (
                    <button
                      key={m.machine_id}
                      className={'mg-box mg-unit ' + (good ? 'good' : '')}
                      onClick={() => p.open(m.factory_id, m.machine_id)}
                    >
                      <div>
                        <strong>{m.machine_name || m.machine_id}</strong>
                        <ArrowUpRight size={18} />
                      </div>
                      <p>
                        {
                          data.factories.find((f) => f.id === m.factory_id)
                            ?.name
                        }
                      </p>
                      <Ring
                        good={good}
                        value={v}
                        target={m.values.temperature_target}
                      />
                      <div className="mg-temp">
                        {typeof v === 'number' && m.quality === 'GOOD'
                          ? v.toLocaleString('tr-TR', {
                              minimumFractionDigits: 1,
                              maximumFractionDigits: 1,
                            })
                          : '—'}
                        <span> °C</span>
                      </div>
                      <div className="heat-target">
                        Hedef{' '}
                        {good && typeof m.values.temperature_target === 'number'
                          ? m.values.temperature_target.toLocaleString(
                              'tr-TR',
                            ) + ' °C'
                          : '—'}
                      </div>
                      <div className="mg-time">
                        <span>
                          {good
                            ? '● Güncel'
                            : m.quality === 'GOOD'
                              ? 'Eski ölçüm'
                              : 'Geçersiz ölçüm'}
                        </span>
                        <time>{clock(m.timestamp)}</time>
                      </div>
                    </button>
                  )
                })}
              </div>
              {!units.length && <p>Görüntülenebilir ölçüm yok.</p>}
              <div className="mg-title">
                <h2>Modüller</h2>
              </div>
              <div className="mg-modules">
                {(
                  [
                    [
                      'mes',
                      'Üretim yönetimi',
                      'İş emirleri, vardiyalar ve fire',
                      ClipboardList,
                    ],
                    [
                      'stock',
                      'Stok ve depo',
                      'Hammadde, mamul ve maliyet',
                      Warehouse,
                    ],
                    [
                      'purchases',
                      'Satın alma',
                      'Tedarikçiler, teslimat ve fiyatlar',
                      ShoppingCart,
                    ],
                    ...extra.map(
                      ([id, label, I, desc]) => [id, label, desc, I] as const,
                    ),
                    ['facilities', 'Fabrikalar', 'Tesis listesi', Building2],
                    ['overview', 'Operasyon', 'Grafikler ve geçmiş', Activity],
                    ['events', 'Alarmlar', 'Son olaylar', Bell],
                    ['gateways', 'Gateway', 'Bağlantı ve kuyruk', Radio],
                    [
                      'access',
                      'Yetkilendirme',
                      data.admin ? 'Kullanıcılar ve roller' : 'Kendi erişimim',
                      ShieldCheck,
                    ],
                  ] as const
                ).map(([href, name, desc, I]) => (
                  <a key={href} href={'#' + href}>
                    <I />
                    <div>
                      <strong>{name}</strong>
                      <p>{desc}</p>
                    </div>
                    <ChevronRight size={17} />
                  </a>
                ))}
              </div>
            </>
          )}
        </div>
      </main>
      <nav className="mg-bottom">
        {mobile
          .filter(([k]) => ['home', 'overview', 'mes', 'stock'].includes(k))
          .map(([k, , I]) => link(k, compact[k], I))}
        <button
          type="button"
          onClick={() => drawer.current?.showModal()}
          aria-haspopup="dialog"
          aria-current={
            !['home', 'overview', 'mes', 'stock'].includes(p.page)
              ? 'page'
              : undefined
          }
        >
          <Ellipsis size={19} />
          Diğer
        </button>
      </nav>
      <dialog
        ref={drawer}
        className="app-drawer"
        aria-label="Tüm modüller"
        onClick={(e) => {
          if (e.target === drawer.current) drawer.current.close()
        }}
      >
        <div>
          <div className="mg-title">
            <h2>Modüller</h2>
            <button aria-label="Kapat" onClick={() => drawer.current?.close()}>
              <X size={20} />
            </button>
          </div>
          <nav
            onClick={(e) => {
              if ((e.target as Element).closest('a')) drawer.current?.close()
            }}
          >
            {nav.map(([k, l, I]) => link(k, l, I))}
            {link('events', 'Alarmlar', Bell)}
            {link('gateways', 'Gateway', Radio)}
          </nav>
        </div>
      </dialog>
    </section>
  )
}

function Access({
  data,
  token,
  tenant,
}: {
  data: Directory
  token: string
  tenant: string
}) {
  const [q, search] = useState(''),
    [filter, choose] = useState('')
  const list = data.people.filter(
    (m) =>
      (!filter || filter === m.role) &&
      [m.name, m.email]
        .join(' ')
        .toLocaleLowerCase('tr')
        .includes(q.toLocaleLowerCase('tr').trim()),
  )
  return (
    <>
      {data.admin ? (
        <div className="mg-tools">
          <label>
            <Search size={18} />
            <input
              value={q}
              onChange={(e) => search(e.target.value)}
              placeholder="Ad veya e-posta ara"
              aria-label="Kullanıcı ara"
            />
          </label>
          <select
            aria-label="Rol filtresi"
            value={filter}
            onChange={(e) => choose(e.target.value)}
          >
            <option value="">Tüm roller</option>
            {Array.from(new Set(data.people.map((m) => m.role))).map((r) => (
              <option key={r} value={r}>
                {role(r)}
              </option>
            ))}
          </select>
        </div>
      ) : (
        <p>
          Yalnızca kendi hesabınızı görebilirsiniz. Rol ve fabrika atamalarını
          şirket yöneticiniz yönetir.
        </p>
      )}
      {!list.length && <p>Kullanıcı bulunamadı.</p>}
      {list.map((m) => (
        <PersonRow key={m.id} m={m} token={token} tenant={tenant} data={data} />
      ))}
    </>
  )
}
function PersonRow({
  m,
  token,
  tenant,
  data,
}: {
  m: Person
  token: string
  tenant: string
  data: Directory
}) {
  const [plan, edit] = useState<Plan>(
    m.draft || { role: m.role, factories: m.factories },
  )
  const [saved, save] = useState(!!m.draft),
    [result, msg] = useState(''),
    [busy, wait] = useState(false)
  const [baseline, remember] = useState(plan)
  const changed =
    plan.role !== baseline.role ||
    [...plan.factories].sort().join() !== [...baseline.factories].sort().join()
  function change(d: Plan) {
    edit(d)
    msg('')
  }
  async function submit(e: React.FormEvent) {
    e.preventDefault()
    wait(true)
    try {
      const res = await fetch('/api/management/' + tenant + '/draft', {
        method: 'POST',
        headers: {
          Authorization: 'Bearer ' + token,
          'Content-Type': 'application/json',
        },
        body: JSON.stringify({
          member: m.id,
          role: plan.role,
          factories: plan.factories,
        }),
      })
      if (!res.ok) throw Error()
      remember(plan)
      save(true)
      msg('Taslak kaydedildi. Geçerli erişim değişmedi.')
    } catch {
      msg('Taslak kaydedilemedi. Yetkinizi ve bağlantıyı kontrol edin.')
    } finally {
      wait(false)
    }
  }
  return (
    <article className="mg-box mg-person">
      <div className="mg-user">
        <UsersRound />
        <div>
          <strong>{m.name || m.email}</strong>
          <p>{m.email}</p>
        </div>
        <span>{statuses[m.status] || m.status}</span>
      </div>
      <div className="mg-rights">
        <div>
          <small>GEÇERLİ ROL</small>
          <b>{role(m.role)}</b>
        </div>
        <div>
          <small>ERİŞİLEBİLEN FABRİKALAR</small>
          <b>
            {data.factories
              .filter((f) => m.factories.includes(f.id))
              .map((f) => f.name)
              .join(' · ') || 'Yok'}
          </b>
        </div>
      </div>
      {m.editable && (
        <details>
          <summary>
            {saved ? 'Yetki taslağını düzenle' : 'Yetki taslağı oluştur'}
          </summary>
          <form className="access-plan" onSubmit={submit}>
            <p>
              Taslak yalnızca sizin için kaydedilir. Bu pilotta rol ve erişim
              değişiklikleri uygulanmaz.
            </p>
            <fieldset disabled={busy}>
              <label>
                Önerilen rol{' '}
                <select
                  value={plan.role}
                  onChange={(e) => change({ ...plan, role: e.target.value })}
                >
                  {data.roles.map((r) => (
                    <option key={r} value={r}>
                      {role(r)}
                    </option>
                  ))}
                </select>
              </label>
              <div className="scope-title">
                Fabrika erişimi <b>{plan.factories.length} seçili</b>
              </div>
              {data.factories
                .filter((f) => f.active)
                .map((f) => (
                  <label key={f.id} className="site-option">
                    <input
                      type="checkbox"
                      checked={plan.factories.includes(f.id)}
                      onChange={(e) =>
                        change({
                          ...plan,
                          factories: e.target.checked
                            ? [...plan.factories, f.id]
                            : plan.factories.filter((id) => id !== f.id),
                        })
                      }
                    />
                    {f.name}
                  </label>
                ))}
              <div className="proposal">
                <small>ÖNERİLEN ERİŞİM</small>
                <strong>
                  {role(m.role)} → {role(plan.role)}
                </strong>
                <span>
                  {data.factories
                    .filter((f) => plan.factories.includes(f.id))
                    .map((f) => f.name)
                    .join(' · ') || 'Fabrika seçilmedi'}
                </span>
              </div>
              <div className="draft-actions">
                <button
                  type="button"
                  disabled={!changed}
                  onClick={() => change(baseline)}
                >
                  Geri al
                </button>
                <button disabled={!changed && saved}>
                  {busy ? 'Kaydediliyor…' : 'Taslağı kaydet'}
                </button>
              </div>
            </fieldset>
            <span role="status">{result}</span>
          </form>
        </details>
      )}
    </article>
  )
}
