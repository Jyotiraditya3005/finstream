import {
  TrendingUp, Users, ShieldX, AlertTriangle,
  DollarSign, Zap,
} from 'lucide-react'
import StatCard       from '../components/StatCard'
import PipelineHealth from '../components/PipelineHealth'
import VolumeChart    from '../components/VolumeChart'
import RiskTable      from '../components/RiskTable'
import { useGlobalSummary } from '../hooks/useFinStream'

function fmt(n) {
  if (!n && n !== 0) return '—'
  if (n >= 1e9) return `$${(n / 1e9).toFixed(2)}B`
  if (n >= 1e6) return `$${(n / 1e6).toFixed(2)}M`
  if (n >= 1e3) return `$${(n / 1e3).toFixed(1)}K`
  return `$${n}`
}

function fmtNum(n) {
  if (!n && n !== 0) return '—'
  if (n >= 1e6) return `${(n / 1e6).toFixed(2)}M`
  if (n >= 1e3) return `${(n / 1e3).toFixed(1)}K`
  return String(n)
}

export default function Overview() {
  const { data: g, loading } = useGlobalSummary()

  const cards = [
    {
      label:  'Total Volume (24h)',
      value:  loading ? '…' : fmt(g?.total_volume_usd),
      sub:    'Normalised to USD',
      accent: 'accent',
      icon:   DollarSign,
    },
    {
      label:  'Transactions (24h)',
      value:  loading ? '…' : fmtNum(g?.total_transactions),
      sub:    '~10K events/sec peak',
      accent: 'green',
      icon:   Zap,
    },
    {
      label:  'Active Accounts',
      value:  loading ? '…' : fmtNum(g?.active_accounts),
      sub:    'Unique in Gold layer',
      accent: 'purple',
      icon:   Users,
    },
    {
      label:  'Critical Transactions',
      value:  loading ? '…' : fmtNum(g?.total_critical_transactions),
      sub:    'Risk tier = CRITICAL',
      accent: 'red',
      icon:   ShieldX,
    },
    {
      label:  'At-Risk Volume',
      value:  loading ? '…' : fmt(g?.total_at_risk_volume_usd),
      sub:    'HIGH + CRITICAL tiers',
      accent: 'yellow',
      icon:   AlertTriangle,
    },
    {
      label:  'Avg Risk Score',
      value:  loading ? '…' : g ? `${(g.global_avg_risk_score * 100).toFixed(1)}%` : '—',
      sub:    'Composite weighted score',
      accent: 'accent',
      icon:   TrendingUp,
    },
  ]

  return (
    <div className="space-y-5 animate-slide-up">
      {/* Header */}
      <div>
        <h1 className="font-display font-700 text-xl text-fin-text">Overview</h1>
        <p className="text-fin-dim text-xs mt-0.5 font-mono">
          Real-time financial pipeline metrics · auto-refreshes every 15s
        </p>
      </div>

      {/* KPI grid */}
      <div className="grid grid-cols-3 gap-3">
        {cards.map((c, i) => <StatCard key={i} {...c} />)}
      </div>

      {/* Volume chart */}
      <VolumeChart />

      {/* Bottom row */}
      <div className="grid grid-cols-2 gap-4">
        <PipelineHealth />
        <RiskTable />
      </div>
    </div>
  )
}
