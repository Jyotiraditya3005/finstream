import {
  AreaChart, Area, XAxis, YAxis, CartesianGrid,
  Tooltip, ResponsiveContainer, BarChart, Bar, Legend,
} from 'recharts'
import { useVolumeTimeseries } from '../hooks/useFinStream'

function fmt(n) {
  if (n >= 1e6) return `$${(n / 1e6).toFixed(1)}M`
  if (n >= 1e3) return `$${(n / 1e3).toFixed(0)}K`
  return `$${n}`
}

const CustomTooltip = ({ active, payload, label }) => {
  if (!active || !payload?.length) return null
  return (
    <div className="bg-fin-surface border border-fin-border rounded-lg p-3 text-xs font-mono shadow-xl">
      <div className="text-fin-dim mb-2">{label}</div>
      {payload.map((p, i) => (
        <div key={i} className="flex gap-3 justify-between">
          <span style={{ color: p.color }}>{p.name}</span>
          <span className="text-fin-text">
            {p.name === 'volume_usd' ? fmt(p.value) : p.value?.toLocaleString()}
          </span>
        </div>
      ))}
    </div>
  )
}

export default function VolumeChart() {
  const { data, loading } = useVolumeTimeseries()

  if (loading) return (
    <div className="bg-fin-surface border border-fin-border rounded-lg p-4">
      <div className="h-64 bg-fin-muted rounded animate-pulse" />
    </div>
  )

  return (
    <div className="bg-fin-surface border border-fin-border rounded-lg p-4">
      <div className="flex items-center justify-between mb-4">
        <h2 className="font-display font-600 text-sm text-fin-text">
          Transaction Volume — Last 24h
        </h2>
        <div className="flex gap-3 text-[10px] font-mono text-fin-dim">
          <span className="flex items-center gap-1">
            <span className="w-2 h-0.5 bg-fin-accent inline-block" /> Volume USD
          </span>
          <span className="flex items-center gap-1">
            <span className="w-2 h-0.5 bg-fin-purple inline-block" /> Risk Events
          </span>
        </div>
      </div>

      <ResponsiveContainer width="100%" height={220}>
        <AreaChart data={data} margin={{ top: 5, right: 5, left: 0, bottom: 0 }}>
          <defs>
            <linearGradient id="volGrad" x1="0" y1="0" x2="0" y2="1">
              <stop offset="5%"  stopColor="#00D4FF" stopOpacity={0.2} />
              <stop offset="95%" stopColor="#00D4FF" stopOpacity={0}   />
            </linearGradient>
            <linearGradient id="riskGrad" x1="0" y1="0" x2="0" y2="1">
              <stop offset="5%"  stopColor="#9B6BFF" stopOpacity={0.2} />
              <stop offset="95%" stopColor="#9B6BFF" stopOpacity={0}   />
            </linearGradient>
          </defs>
          <CartesianGrid strokeDasharray="3 3" stroke="#1A2540" vertical={false} />
          <XAxis
            dataKey="hour"
            tick={{ fill: '#5A7099', fontSize: 10, fontFamily: 'JetBrains Mono' }}
            axisLine={false} tickLine={false}
            interval={3}
          />
          <YAxis
            tick={{ fill: '#5A7099', fontSize: 10, fontFamily: 'JetBrains Mono' }}
            axisLine={false} tickLine={false}
            tickFormatter={v => fmt(v)}
            width={52}
          />
          <Tooltip content={<CustomTooltip />} />
          <Area
            type="monotone" dataKey="volume_usd" name="volume_usd"
            stroke="#00D4FF" strokeWidth={1.5}
            fill="url(#volGrad)"
          />
          <Area
            type="monotone" dataKey="risk_events" name="risk_events"
            stroke="#9B6BFF" strokeWidth={1.5}
            fill="url(#riskGrad)"
          
          />
        </AreaChart>
      </ResponsiveContainer>

      {/* Throughput bar */}
      <div className="mt-4">
        <div className="text-[10px] font-mono text-fin-dim mb-2 uppercase tracking-wider">
          Txn Count per Hour
        </div>
        <ResponsiveContainer width="100%" height={60}>
          <BarChart data={data} margin={{ top: 0, right: 5, left: 0, bottom: 0 }}>
            <Bar dataKey="txn_count" fill="#00D4FF" opacity={0.4} radius={[2,2,0,0]} />
            <XAxis dataKey="hour" hide />
            <Tooltip
              content={({ active, payload, label }) =>
                active && payload?.length ? (
                  <div className="bg-fin-surface border border-fin-border rounded px-2 py-1 text-[10px] font-mono">
                    {label}: {payload[0]?.value?.toLocaleString()} txns
                  </div>
                ) : null
              }
            />
          </BarChart>
        </ResponsiveContainer>
      </div>
    </div>
  )
}
