import { useRiskAccounts } from '../hooks/useFinStream'
import { ShieldAlert, ShieldX, Clock } from 'lucide-react'

function RiskBadge({ tier }) {
  const styles = {
    CRITICAL: 'bg-fin-red/10    text-fin-red    border-fin-red/30',
    HIGH:     'bg-fin-yellow/10 text-fin-yellow border-fin-yellow/30',
    MEDIUM:   'bg-fin-purple/10 text-fin-purple border-fin-purple/30',
    LOW:      'bg-fin-green/10  text-fin-green  border-fin-green/30',
  }
  return (
    <span className={`text-[9px] font-mono px-1.5 py-0.5 rounded border uppercase tracking-wider
                      ${styles[tier] ?? styles.MEDIUM}`}>
      {tier}
    </span>
  )
}

function ScoreBar({ score }) {
  const color = score > 0.75 ? '#FF4D6A' : score > 0.5 ? '#FFD44D' : '#9B6BFF'
  return (
    <div className="flex items-center gap-2">
      <div className="h-1.5 w-20 bg-fin-border rounded-full overflow-hidden">
        <div className="h-full rounded-full" style={{ width: `${score * 100}%`, background: color }} />
      </div>
      <span className="text-[10px] font-mono text-fin-dim">{(score * 100).toFixed(1)}%</span>
    </div>
  )
}

function timeAgo(iso) {
  if (!iso) return '—'
  const diff = (Date.now() - new Date(iso).getTime()) / 1000
  if (diff < 60)   return `${Math.round(diff)}s ago`
  if (diff < 3600) return `${Math.round(diff / 60)}m ago`
  return `${Math.round(diff / 3600)}h ago`
}

export default function RiskTable() {
  const { data, loading, mock } = useRiskAccounts()
  const accounts = data ?? []

  return (
    <div className="bg-fin-surface border border-fin-border rounded-lg p-4">
      <div className="flex items-center justify-between mb-4">
        <div className="flex items-center gap-2">
          <ShieldAlert size={14} className="text-fin-red" />
          <h2 className="font-display font-600 text-sm text-fin-text">
            Elevated Risk Accounts
          </h2>
          <span className="text-[10px] font-mono text-fin-dim bg-fin-muted px-2 py-0.5 rounded">
            {accounts.length}
          </span>
        </div>
        {mock && (
          <span className="text-[10px] font-mono text-fin-yellow bg-fin-yellow/10
                           border border-fin-yellow/20 px-2 py-0.5 rounded">DEMO</span>
        )}
      </div>

      {loading ? (
        <div className="space-y-2">
          {[...Array(6)].map((_, i) => (
            <div key={i} className="h-10 bg-fin-muted rounded animate-pulse" />
          ))}
        </div>
      ) : (
        <div className="overflow-auto max-h-96">
          <table className="w-full text-xs">
            <thead>
              <tr className="border-b border-fin-border">
                {['Account', 'Tier', 'Risk Score', 'Critical Txns', 'At-Risk Volume', 'Last Event'].map(h => (
                  <th key={h} className="text-left py-2 px-2 text-[10px] font-mono
                                         uppercase tracking-wider text-fin-dim font-400">
                    {h}
                  </th>
                ))}
              </tr>
            </thead>
            <tbody>
              {accounts.map((a, i) => (
                <tr key={i}
                    className="border-b border-fin-border/50 hover:bg-fin-muted/30
                               transition-colors duration-100">
                  <td className="py-2.5 px-2 font-mono text-fin-accent text-[11px]">
                    {a.account_id}
                  </td>
                  <td className="py-2.5 px-2">
                    <RiskBadge tier={a.risk_tier} />
                  </td>
                  <td className="py-2.5 px-2">
                    <ScoreBar score={a.avg_composite_score} />
                  </td>
                  <td className="py-2.5 px-2 font-mono text-fin-red text-center">
                    {a.critical_txn_count}
                  </td>
                  <td className="py-2.5 px-2 font-mono text-fin-yellow">
                    ${(a.high_risk_volume_usd / 1000).toFixed(0)}K
                  </td>
                  <td className="py-2.5 px-2 font-mono text-fin-dim text-[10px]">
                    <div className="flex items-center gap-1">
                      <Clock size={9} />
                      {timeAgo(a.last_critical_txn_ts)}
                    </div>
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      )}
    </div>
  )
}
