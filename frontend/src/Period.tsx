import React, { useState, useEffect } from 'react'
export type Sample = {
  time: number
  actual: number | null
  target: number | null
}
export function buckets(rows: Sample[], seconds: number) {
  const width = seconds * 1000
  const result: Sample[] = []
  let slot = -1,
    last = -1,
    total = 0,
    count = 0,
    goal = 0,
    n = 0
  function breakLine(time: number) {
    if (result.length && result[result.length - 1].actual !== null)
      result.push({ time, actual: null, target: null })
    slot = -1
  }
  for (const r of rows) {
    if (!Number.isFinite(r.time)) continue
    if (last >= 0 && r.time - last > 15000) breakLine(last + 1)
    last = r.time
    if (r.actual === null || !Number.isFinite(r.actual)) {
      breakLine(r.time)
      continue
    }
    const key = Math.floor(r.time / width)
    if (slot !== key || !width) {
      slot = key
      total = count = goal = n = 0
      result.push({ ...r })
    }
    total += r.actual
    count++
    if (r.target !== null && Number.isFinite(r.target)) {
      goal += r.target
      n++
    }
    if (width)
      result[result.length - 1] = {
        time: r.time,
        actual: +(total / count).toFixed(2),
        target: n ? +(goal / n).toFixed(2) : null,
      }
  }
  return result
}
export function usePeriod() {
  const [period, set] = useState(() => {
    const v = localStorage.getItem('forge-trend-period')
    return v !== null && [0, 5, 10, 30, 60, 300].includes(+v) ? +v : 10
  })
  useEffect(() => {
    const update = (event: Event) => set((event as CustomEvent<number>).detail)
    window.addEventListener('forge-period', update)
    return () => window.removeEventListener('forge-period', update)
  }, [])
  return [
    period,
    (n: number) => {
      set(n)
      window.dispatchEvent(new CustomEvent('forge-period',{detail:n}))
      localStorage.setItem('forge-trend-period', String(n))
    },
  ] as const
}
export function Period({
  value,
  set,
}: {
  value: number
  set: (n: number) => void
}) {
  return (
    <div className="period" role="group" aria-label="Sıcaklık ortalama aralığı">
      {[0, 5, 10, 30, 60, 300].map((n) => (
        <button
          type="button"
          key={n}
          aria-pressed={value === n}
          onClick={() => set(n)}
        >
          {n === 0 ? 'Ham' : n < 60 ? n + ' sn' : n / 60 + ' dk'}
        </button>
      ))}
      <small>
        {value ? 'Aralık ortalaması' : 'Tekil ölçümler'} · Eksik veya geçersiz
        veride çizgi kesilir.
      </small>
    </div>
  )
}
