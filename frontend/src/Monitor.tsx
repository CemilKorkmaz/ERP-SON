import React, { useState, useMemo, useEffect } from 'react'
import { Activity, Radio, Bell, Flame, RefreshCw } from 'lucide-react'
import {
  Area,
  AreaChart,
  CartesianGrid,
  ResponsiveContainer,
  Tooltip,
  XAxis,
  YAxis,
} from 'recharts'
import { MachineDetail } from './MachineDetail'
import { Period, buckets, usePeriod } from './Period'
import './monitor.css'
type Unit = {
  machine_id: string
  machine_name?: string
  tenant_id?: string
  factory_id: string
  gateway_id?: string
  source: string
  quality: string
  timestamp: string
  values: Record<string, unknown>
}
type Props = {
  tenant: string
  page: string
  token: string
  machines: Unit[]
  history: Unit[]
  alarms: any[]
  health: any[]
  available: boolean
  online: boolean
  stream: boolean
  fresh: (x: Unit) => boolean
  label: (x: Unit) => string
  factory: (x: Unit) => string
  selected: string
  select: (id: string) => void
  reload: () => void
}
const time = (s: number | string) =>
  new Date(s).toLocaleTimeString('tr-TR', { timeZone: 'Europe/Istanbul' })
const value = (n: unknown) =>
  typeof n === 'number' && Number.isFinite(n) ? n : null
const temp = (n: unknown) =>
  value(n) === null
    ? '—'
    : value(n)!.toLocaleString('tr-TR', { maximumFractionDigits: 2 }) + ' °C'
export function Monitor(p: Props) {
  const [period, set] = usePeriod(),
    [detail, open] = useState(''),
    [filter, change] = useState(''),
    [query, search] = useState(''),
    [status, show] = useState(''),
    [alarmState, alarm] = useState('')
  const all = p.machines.filter((x) => x.tenant_id === p.tenant)
  const units = all.filter((x) => !filter || x.factory_id === filter)
  const unit = units.find((x) => x.machine_id === p.selected) || units[0]
  const machine = units.find((x) => x.machine_id === detail)
  useEffect(() => {
    if (unit && unit.machine_id !== p.selected) p.select(unit.machine_id)
  }, [unit?.machine_id, p.selected])
  useEffect(() => open(''), [p.page])
  const chart = useMemo(
    () =>
      buckets(
        p.history
          .filter(
            (r) =>
              r.machine_id === unit?.machine_id &&
              r.tenant_id === p.tenant &&
              r.factory_id === unit?.factory_id,
          )
          .map((r) => ({
            time: Date.parse(r.timestamp),
            actual:
              r.quality === 'GOOD' ? value(r.values.temperature_actual) : null,
            target:
              r.quality === 'GOOD' ? value(r.values.temperature_target) : null,
          })),
        period,
      ),
    [p.history, unit?.machine_id, unit?.factory_id, p.tenant, period],
  )
  const alerts = p.alarms.filter(
    (a) => a.tenant_id === p.tenant && (!filter || a.factory_id === filter),
  )
  const gateways = [...new Set(units.map((x) => x.gateway_id).filter(Boolean))]
  const state = (x: Unit) =>
    x.quality !== 'GOOD'
      ? 'Kalite sorunu'
      : p.fresh(x)
        ? 'Güncel'
        : 'Eski / eksik'
  const visible = units.filter(
    (x) =>
      (!status || state(x) === status) &&
      p
        .label(x)
        .toLocaleLowerCase('tr')
        .includes(query.toLocaleLowerCase('tr')),
  )
  return (
    <section className="monitor">
      <div className="mon-nav">
        {(
          [
            ['overview', 'Operasyon', Activity],
            ['events', 'Alarmlar', Bell],
            ['gateways', 'Gateway', Radio],
          ] as const
        ).map(([id, label, I]) => (
          <a
            key={id}
            aria-current={
              p.page === id || (id === 'overview' && p.page === 'machines')
                ? 'page'
                : undefined
            }
            href={'#' + id}
          >
            <I size={17} />
            {label}
          </a>
        ))}
      </div>
      <div className="mon-tools">
        <select
          aria-label="Fabrika"
          value={filter}
          onChange={(e) => {
            change(e.target.value)
            open('')
          }}
        >
          <option value="">Tüm fabrikalar</option>
          {[...new Map(all.map((x) => [x.factory_id, p.factory(x)]))].map(
            ([id, name]) => (
              <option key={id} value={id}>
                {name}
              </option>
            ),
          )}
        </select>
        <button onClick={p.reload}>
          <RefreshCw size={16} /> Yenile
        </button>
      </div>
      {machine ? (
        <MachineDetail
          key={machine.machine_id}
          machine={machine}
          token={p.token}
          fresh={p.fresh(machine)}
          name={p.label(machine)}
          factoryName={p.factory(machine)}
          onBack={() => open('')}
        />
      ) : (
        <>
          <div className="mes-nums">
            <div>
              <span>Güncel fırın</span>
              <b>
                {units.filter(p.fresh).length} / {units.length}
              </b>
            </div>
            <div>
              <span>Brülör aktif</span>
              <b>
                {
                  units.filter(
                    (x) => p.fresh(x) && x.values.burner_active === true,
                  ).length
                }
              </b>
            </div>
            <div>
              <span>Aktif alarm</span>
              <b>
                {p.available
                  ? alerts.filter((x) => x.status === 'active').length
                  : '—'}
              </b>
            </div>
            <div>
              <span>Veri akışı</span>
              <b>{!p.online ? 'Kesildi' : p.stream ? 'Canlı' : 'Periyodik'}</b>
            </div>
          </div>
          {p.page === 'events' ? (
            <>
              <div className="mon-tools">
                <h2>Alarm geçmişi</h2>
                <select
                  aria-label="Alarm durumu"
                  value={alarmState}
                  onChange={(e) => alarm(e.target.value)}
                >
                  <option value="">Tüm durumlar</option>
                  <option value="active">Aktif</option>
                  <option value="ended">Sona erdi</option>
                </select>
              </div>
              {!p.available ? (
                <p role="alert">Alarm verileri alınamadı.</p>
              ) : !alerts.some(
                  (a) => !alarmState || a.status === alarmState,
                ) ? (
                <article className="mg-box">
                  Bu seçimde alarm kaydı yok.
                </article>
              ) : (
                alerts
                  .filter((a) => !alarmState || a.status === alarmState)
                  .map((a, i) => (
                    <article className="mg-box" key={i}>
                      <small>
                        {new Date(a.timestamp).toLocaleString('tr-TR', {
                          timeZone: 'Europe/Istanbul',
                        })}{' '}
                        · {a.severity}
                      </small>
                      <h2>{a.title || a.alarm_code}</h2>
                      <p>
                        {units.find((x) => x.machine_id === a.machine_id)
                          ?.machine_name || a.machine_id}{' '}
                        ·{' '}
                        {a.status === 'active'
                          ? 'Aktif'
                          : a.status === 'ended'
                            ? 'Sona erdi'
                            : a.status}
                      </p>
                    </article>
                  ))
              )}
            </>
          ) : p.page === 'gateways' ? (
            <>
              {!gateways.length && <p>Gateway ölçümü bulunmuyor.</p>}
              {gateways.map((id) => {
                const group = units
                  .filter((x) => x.gateway_id === id)
                  .sort(
                    (a, b) => Date.parse(b.timestamp) - Date.parse(a.timestamp),
                  )
                const latest = group[0],
                  h = p.health.find((x) => x.gateway_id === id)
                return (
                  <article key={id} className="mg-box">
                    <small>
                      {p.factory(latest)} ·{' '}
                      {latest.source === 'simulation'
                        ? 'Simülasyon'
                        : latest.source}
                    </small>
                    <h2>
                      {p.fresh(latest)
                        ? 'Telemetri güncel'
                        : 'Telemetri eski / eksik'}
                    </h2>
                    <p>{id}</p>
                    <p>
                      Son ölçüm{' '}
                      {new Date(latest.timestamp).toLocaleString('tr-TR', {
                        timeZone: 'Europe/Istanbul',
                      })}{' '}
                      · API {p.online ? 'erişilebilir' : 'bağlantı yok'}
                    </p>
                    <div className="mes-nums">
                      {[
                        ['Kuyruk', h?.pending_count],
                        ['Canlı', h?.details?.live_pending],
                        ['Geçmiş', h?.details?.history_pending],
                        ['Hata', h?.details?.error_queue],
                      ].map(([k, v]) => (
                        <div key={k}>
                          <span>{k}</span>
                          <b>{v ?? '—'}</b>
                        </div>
                      ))}
                    </div>
                    <p>
                      Engelli {h?.details?.blocked_pending ?? '—'} · En eski
                      kayıt {h?.details?.oldest_pending_age_seconds ?? '—'} sn
                    </p>
                    <h3>Servis güncellemeleri</h3>
                    {!h?.updates?.length && <p>Henüz güncelleme bildirimi yok.</p>}
                    {h?.updates?.map((r:{update_code:string,sequence:number,at:string}) => (
                      <p key={r.at}><strong style={{color:r.update_code==='OK'?'#45d9b1':'#ffad77'}}>{r.update_code}</strong> · Paket {r.sequence} · {({
                        OK:'Ölçüm aktarımı doğrulandı',U01:'İndirme başarısız',U02:'İmza geçersiz',U03:'Paket bozuk',U04:'Ön kontrol başarısız',U05:'Yedekleme hatası',U06:'Sürüm başarısız, önceki sürüm seçildi',U07:'Geçiş yarıda kaldı',U08:'Hazırlık hatası'
                      } as Record<string,string>)[r.update_code]} · {new Date(r.at).toLocaleString('tr-TR')}</p>
                    ))}
                    {group.map((x) => (
                      <p key={x.machine_id}>
                        {p.label(x)} · {state(x)} · {time(x.timestamp)}
                      </p>
                    ))}
                  </article>
                )
              })}
            </>
          ) : (
            <>
              <div className="mon-tools">
                <input
                  aria-label="Fırın ara"
                  type="search"
                  placeholder="Fırın ara"
                  value={query}
                  onChange={(e) => search(e.target.value)}
                />
                <select
                  aria-label="Veri durumu"
                  value={status}
                  onChange={(e) => show(e.target.value)}
                >
                  <option value="">Tüm durumlar</option>
                  {['Güncel', 'Eski / eksik', 'Kalite sorunu'].map((v) => (
                    <option key={v}>{v}</option>
                  ))}
                </select>
              </div>
              <div className="mon-cards">
                {visible.map((x) => (
                  <article
                    className="mg-box"
                    key={x.machine_id}
                    data-selected={unit === x}
                  >
                    <small>
                      {p.factory(x)} · {state(x)}
                    </small>
                    <h2>
                      <Flame size={17} /> {p.label(x)}
                    </h2>
                    <strong>
                      {x.quality === 'GOOD'
                        ? temp(x.values.temperature_actual)
                        : '—'}
                    </strong>
                    <p>
                      {p.fresh(x) ? 'Ölçüm' : 'Son kayıt'} {time(x.timestamp)} ·
                      Hedef {temp(x.values.temperature_target)}
                    </p>
                    <div className="mon-tools">
                      <button
                        aria-pressed={unit === x}
                        onClick={() => p.select(x.machine_id)}
                      >
                        Grafik
                      </button>
                      <button onClick={() => open(x.machine_id)}>
                        Detay ↗
                      </button>
                    </div>
                  </article>
                ))}
              </div>
              {!visible.length && <p>Eşleşen fırın yok.</p>}
              {unit && (
                <article className="mg-box mon-chart">
                  <div className="mon-tools">
                    <h2>Sıcaklık trendi</h2>
                    <select
                      aria-label="Trend makinesi"
                      value={unit.machine_id}
                      onChange={(e) => p.select(e.target.value)}
                    >
                      {units.map((x) => (
                        <option key={x.machine_id} value={x.machine_id}>
                          {p.label(x)}
                        </option>
                      ))}
                    </select>
                  </div>
                  <p>
                    <strong>Ölçülen</strong> ·{' '}
                    <span style={{ color: '#edaa55' }}>Hedef</span> · °C ·{' '}
                    {state(unit)}
                  </p>
                  <Period value={period} set={set} />
                  {!chart.length ? (
                    <p>Ölçüm bekleniyor.</p>
                  ) : (
                    <div style={{ height: 260 }}>
                      <ResponsiveContainer width="100%" height="100%">
                        <AreaChart
                          data={chart}
                          margin={{ left: -14, right: 8 }}
                        >
                          <CartesianGrid stroke="#2b414e" vertical={false} />
                          <XAxis
                            dataKey="time"
                            type="number"
                            domain={['dataMin', 'dataMax']}
                            tickFormatter={time}
                            tick={{ fontSize: 10, fill: '#a6bac6' }}
                            minTickGap={26}
                          />
                          <YAxis
                            domain={['dataMin - 15', 'dataMax + 15']}
                            tick={{ fontSize: 11, fill: '#a6bac6' }}
                          />
                          <Tooltip
                            labelFormatter={(v) => time(Number(v))}
                            contentStyle={{
                              background: '#13232d',
                              border: '1px solid #334857',
                            }}
                          />
                          <Area
                            dataKey="actual"
                            name="Ölçülen °C"
                            fill="#24cda52b"
                            stroke="#46e2bb"
                            strokeWidth={2}
                            isAnimationActive={false}
                            connectNulls={false}
                          />
                          <Area
                            dataKey="target"
                            name="Hedef °C"
                            fill="none"
                            stroke="#edaa55"
                            strokeDasharray="5 5"
                            isAnimationActive={false}
                            connectNulls={false}
                          />
                        </AreaChart>
                      </ResponsiveContainer>
                    </div>
                  )}
                </article>
              )}
            </>
          )}
        </>
      )}
    </section>
  )
}
