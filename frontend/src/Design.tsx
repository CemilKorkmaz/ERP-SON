import React, { useState } from 'react'
import { Sun, Moon, Monitor, Flame } from 'lucide-react'
const modes = ['light', 'dark', 'system']
const current = () => {
  try {
    return localStorage.getItem('forge-appearance') || 'light'
  } catch {
    return 'light'
  }
}
document.documentElement.dataset.appearance = current()
export function Appearance() {
  const [mode, set] = useState(current)
  const i = modes.indexOf(mode)
  const Icon = [Sun, Moon, Monitor][i] || Sun
  const label =
    ['Açık', 'Koyu', 'Sistem'][i] +
    ' görünüm · ' +
    ['Koyu', 'Sistem', 'Açık'][i] +
    ' temaya geç'
  return (
    <button
      className="appearance"
      title={label}
      aria-label={label}
      type="button"
      onClick={() => {
        const next = modes[(i + 1) % 3]
        document.documentElement.dataset.appearance = next
        set(next)
        try {
          localStorage.setItem('forge-appearance', next)
        } catch {}
      }}
    >
      <Icon size={19} />
    </button>
  )
}
export function Mark() {
  return (
    <svg
      className="forge-mark"
      viewBox="0 0 40 40"
      width="36"
      height="36"
      aria-hidden="true"
    >
      <rect width="40" height="40" rx="12" fill="currentColor" />
      <path
        d="M10 11 32 8 26 15 16 17 16 20 26 18 21 24 16 25 16 30 10 33Z"
        fill="#fff"
      />
      <path d="M21 29 29 26 26 32 20 33Z" fill="#b3e5ff" />
    </svg>
  )
}
export function Ring({
  value,
  target,
  good,
}: {
  value: unknown
  target: unknown
  good: boolean
}) {
  const ok =
    good &&
    typeof value === 'number' &&
    typeof target === 'number' &&
    target > 0
  const ratio = ok ? Math.min(1, Math.max(0, value / target)) : 0
  return (
    <div className="heat-ring" aria-hidden="true">
      <svg viewBox="0 0 80 80">
        <circle
          cx="40"
          cy="40"
          r="34"
          fill="none"
          stroke="var(--track)"
          strokeWidth="7"
        />
        <circle
          cx="40"
          cy="40"
          r="34"
          fill="none"
          stroke="currentColor"
          strokeWidth="7"
          pathLength="100"
          strokeDasharray={ratio * 100 + ' 100'}
          transform="rotate(-90 40 40)"
          strokeLinecap="round"
          opacity={ratio ? 1 : 0}
        />
      </svg>
      <Flame size={26} />
    </div>
  )
}
