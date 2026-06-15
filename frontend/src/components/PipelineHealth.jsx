import { usePipelineHealth } from '../hooks/useFinStream'
import { CheckCircle2, AlertTriangle, XCircle, Clock } from 'lucide-react'

const LAYER_META = {
  bronze: { label: 'Bronze',  sub: 'Kafka → Delta', color: '#CD7F32' },
  silver: { label: 'Silver',  sub: 'Spark Streaming', color: '#C0C0C0' },
  gold:   { label: 'Gold',    sub: 'Snowflake',      color: '#FFD700' },
}

function StatusIcon({ status }) {
  if (status === 'healthy') return <CheckCircle2 size={14} className="text-fin-green" />
  if (status === 'stale')   return <AlertTriangle size={14} className="text-fin-yellow" />
  return                           <XCircle      size={14} className="text-fin-red" />
}

function StatusPill({ status }) {
  const cls = {
    healthy: 'bg-fin-green/10  text-fin-green  border-fin-green/20',
    stale:   'bg-fin-yellow/10 text-fin-yellow border-fin-yellow/20',
    error:   'bg-fin-red/10   text-fin-red    border-fin-red/20',
  }[status] ?? 'bg-fin-muted text-fin-dim border-fin-border'

  return (
    <span className={`text-[10px] font-mono px-2 py-0.5 rounded border uppercase tracking-wider ${cls}`}>
      {status}
    </span>
  )
}

function LagBar({ lag }) {
  const pct = Math.min((lag / 30) * 100, 100)
  const color = lag < 5 ? '#00E5A0' : lag < 15 ? '#FFD44D' : '#FF4D6A'
  return (
    <div className="h-1 bg-fin-border rounded-full overflow-hidden mt-2">
      <div
        className="h-full rounded-full transition-all duration-700"
        style={{ width: `${pct}%`, background: color }}
      />
    </div>
  )
}

export default function PipelineHealth() {
  const { data, loading, mock } = usePipelineHealth()

  return (
    <div className="bg-fin-surface border border-fin-border rounded-lg p-4">
      <div className="flex items-center justify-between mb-4">
        <h2 className="font-display font-600 text-sm text-fin-text">Pipeline Health</h2>
        {mock && (
          <span className="text-[10px] font-mono text-fin-yellow bg-fin-yellow/10
                           border border-fin-yellow/20 px-2 py-0.5 rounded">
            DEMO
          </span>
        )}
      </div>

      {loading ? (
        <div className="space-y-3">
          {[0,1,2].map(i => (
            <div key={i} className="h-16 bg-fin-muted rounded animate-pulse" />
          ))}
        </div>
      ) : (
        <div className="space-y-3">
          {(data || []).map((layer, i) => {
            const meta = LAYER_META[layer.component] || { label: layer.component, sub: '', color: '#5A7099' }
            return (
              <div key={i}
                   className="p-3 rounded-md border border-fin-border bg-fin-bg hover:border-fin-muted
                              transition-colors duration-150">
                <div className="flex items-center justify-between">
                  <div className="flex items-center gap-2.5">
                    <StatusIcon status={layer.status} />
                    <div>
                      <div className="flex items-center gap-2">
                        <span className="font-mono font-600 text-xs" style={{ color: meta.color }}>
                          {meta.label}
                        </span>
                        <span className="text-[10px] text-fin-dim">{meta.sub}</span>
                      </div>
                      <div className="text-[10px] text-fin-dim mt-0.5 font-mono">
                        {layer.record_count?.toLocaleString() ?? '—'} records
                      </div>
                    </div>
                  </div>
                  <div className="text-right">
                    <StatusPill status={layer.status} />
                    <div className="flex items-center gap-1 justify-end mt-1 text-[10px] text-fin-dim font-mono">
                      <Clock size={9} />
                      {layer.lag_minutes != null ? `${layer.lag_minutes.toFixed(1)}m lag` : '—'}
                    </div>
                  </div>
                </div>
                <LagBar lag={layer.lag_minutes ?? 0} />
              </div>
            )
          })}
        </div>
      )}

      {/* Medallion flow diagram */}
      <div className="mt-4 pt-3 border-t border-fin-border">
        <div className="flex items-center justify-between text-[10px] font-mono text-fin-dim">
          <span className="text-[#CD7F32]">BRONZE</span>
          <span className="text-fin-border">────────▶</span>
          <span className="text-[#C0C0C0]">SILVER</span>
          <span className="text-fin-border">────────▶</span>
          <span className="text-[#FFD700]">GOLD</span>
          <span className="text-fin-border">────────▶</span>
          <span className="text-fin-accent">SNOWFLAKE</span>
        </div>
      </div>
    </div>
  )
}
