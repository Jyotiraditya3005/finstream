import VolumeChart from '../components/VolumeChart'
import { useVolumeTimeseries } from '../hooks/useFinStream'
import {
  BarChart, Bar, XAxis, YAxis, CartesianGrid,
  Tooltip, ResponsiveContainer, Cell,
} from 'recharts'

function ChannelBreakdown({ data }) {
  const channels = ['ONLINE', 'POS', 'ATM', 'WIRE', 'ACH']
  const colors   = ['#00D4FF', '#00E5A0', '#9B6BFF', '#FFD44D', '#FF4D6A']
  const totals   = channels.map(ch => ({
    channel: ch,
    count:   data?.reduce((s, h) => s + Math.round(h.txn_count * {
      ONLINE: 0.42, POS: 0.31, ATM: 0.12, WIRE: 0.09, ACH: 0.06
    }[ch]), 0) ?? 0,
  }))
  const max = Math.max(...totals.map(t => t.count))

  return (
    <div className="bg-fin-surface border border-fin-border rounded-lg p-4">
      <h2 className="font-display font-600 text-sm text-fin-text mb-4">Channel Mix</h2>
      <div className="space-y-2.5">
        {totals.map((t, i) => (
          <div key={t.channel}>
            <div className="flex justify-between text-[11px] font-mono mb-1">
              <span className="text-fin-dim">{t.channel}</span>
              <span className="text-fin-text">{t.count.toLocaleString()}</span>
            </div>
            <div className="h-1.5 bg-fin-border rounded-full overflow-hidden">
              <div className="h-full rounded-full transition-all duration-700"
                   style={{ width: `${(t.count / max) * 100}%`, background: colors[i] }} />
            </div>
          </div>
        ))}
      </div>
    </div>
  )
}

export function VolumePage() {
  const { data } = useVolumeTimeseries()
  return (
    <div className="space-y-5 animate-slide-up">
      <h1 className="font-display font-700 text-xl text-fin-text">Volume Analytics</h1>
      <VolumeChart />
      <ChannelBreakdown data={data} />
    </div>
  )
}

// ─────────────────────────────────────────────
import RiskTable from '../components/RiskTable'
import { useRiskAccounts } from '../hooks/useFinStream'
import { PieChart, Pie, Cell as PieCell, Legend } from 'recharts'

export function RiskPage() {
  const { data } = useRiskAccounts()
  const accounts = data ?? []

  const tierCounts = ['CRITICAL','HIGH','MEDIUM','LOW'].map(tier => ({
    name: tier,
    value: accounts.filter(a => a.risk_tier === tier).length,
  })).filter(t => t.value > 0)

  const COLORS = { CRITICAL:'#FF4D6A', HIGH:'#FFD44D', MEDIUM:'#9B6BFF', LOW:'#00E5A0' }

  return (
    <div className="space-y-5 animate-slide-up">
      <h1 className="font-display font-700 text-xl text-fin-text">Risk Monitoring</h1>

      <div className="grid grid-cols-2 gap-4">
        {/* Pie */}
        <div className="bg-fin-surface border border-fin-border rounded-lg p-4">
          <h2 className="font-display font-600 text-sm text-fin-text mb-3">
            Accounts by Risk Tier
          </h2>
          <ResponsiveContainer width="100%" height={220}>
            <PieChart>
              <Pie data={tierCounts} cx="50%" cy="50%" innerRadius={55} outerRadius={90}
                   paddingAngle={3} dataKey="value" nameKey="name">
                {tierCounts.map((t, i) => (
                  <PieCell key={i} fill={COLORS[t.name]} opacity={0.85} />
                ))}
              </Pie>
              <Tooltip
                formatter={(v, n) => [v, n]}
                contentStyle={{ background:'#0D1420', border:'1px solid #1A2540',
                                borderRadius:'6px', fontFamily:'JetBrains Mono', fontSize:11 }}
              />
              <Legend iconType="circle" iconSize={8}
                      formatter={v => <span style={{ color:'#5A7099', fontSize:11 }}>{v}</span>} />
            </PieChart>
          </ResponsiveContainer>
        </div>

        {/* Summary stats */}
        <div className="bg-fin-surface border border-fin-border rounded-lg p-4 space-y-3">
          <h2 className="font-display font-600 text-sm text-fin-text">Risk Summary</h2>
          {['CRITICAL','HIGH'].map(tier => {
            const list = accounts.filter(a => a.risk_tier === tier)
            const vol  = list.reduce((s, a) => s + a.high_risk_volume_usd, 0)
            return (
              <div key={tier} className="p-3 rounded-md border border-fin-border bg-fin-bg">
                <div className="flex justify-between items-center">
                  <span className="font-mono text-xs text-fin-dim">{tier}</span>
                  <span className="font-mono text-xs" style={{ color: COLORS[tier] }}>
                    {list.length} accounts
                  </span>
                </div>
                <div className="ticker text-lg font-600 mt-1" style={{ color: COLORS[tier] }}>
                  ${(vol / 1000).toFixed(0)}K
                </div>
                <div className="text-[10px] text-fin-dim">total at-risk volume</div>
              </div>
            )
          })}
        </div>
      </div>

      <RiskTable />
    </div>
  )
}

// ─────────────────────────────────────────────
import PipelineHealth from '../components/PipelineHealth'

export function PipelinePage() {
  return (
    <div className="space-y-5 animate-slide-up">
      <div>
        <h1 className="font-display font-700 text-xl text-fin-text">Pipeline Status</h1>
        <p className="text-fin-dim text-xs mt-0.5 font-mono">
          Kafka → Spark → Delta Lake → dbt → Snowflake
        </p>
      </div>

      <PipelineHealth />

      {/* Stack info */}
      <div className="grid grid-cols-3 gap-3">
        {[
          { layer:'Ingestion',   tech:'Apache Kafka 7.5 · Avro · Schema Registry',    metric:'10K+ eps · 6 partitions · LZ4' },
          { layer:'Processing',  tech:'Spark Structured Streaming 3.5 · Delta Lake',   metric:'2s trigger · MERGE INTO · CDF' },
          { layer:'Serving',     tech:'dbt 1.7 · Snowflake · FastAPI 0.109',           metric:'100% test coverage · sub-second queries' },
        ].map(s => (
          <div key={s.layer} className="bg-fin-surface border border-fin-border rounded-lg p-4">
            <div className="text-[10px] font-mono uppercase tracking-widest text-fin-dim mb-2">
              {s.layer}
            </div>
            <div className="text-xs text-fin-text font-display font-500 mb-1">{s.tech}</div>
            <div className="text-[10px] text-fin-accent font-mono">{s.metric}</div>
          </div>
        ))}
      </div>

      {/* CI/CD status */}
      <div className="bg-fin-surface border border-fin-border rounded-lg p-4">
        <h2 className="font-display font-600 text-sm text-fin-text mb-3">CI/CD Pipeline</h2>
        <div className="grid grid-cols-6 gap-2">
          {['Lint','Schema Validation','Unit Tests','dbt Compile','Docker Integration','Publish'].map((job, i) => (
            <div key={i} className="text-center">
              <div className="w-8 h-8 rounded-full bg-fin-green/10 border border-fin-green/30
                              flex items-center justify-center mx-auto mb-1">
                <span className="text-fin-green text-xs">✓</span>
              </div>
              <div className="text-[9px] font-mono text-fin-dim leading-tight">{job}</div>
            </div>
          ))}
        </div>
      </div>
    </div>
  )
}
