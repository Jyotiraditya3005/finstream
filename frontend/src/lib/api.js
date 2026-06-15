// Mock data — always available, no network needed
export function mockGlobalSummary() {
  return {
    total_transactions:          2847391,
    total_volume_usd:            142839472.50,
    global_avg_risk_score:       0.187,
    total_critical_transactions: 1247,
    total_at_risk_volume_usd:    8472930.00,
    active_accounts:             48291,
    last_updated:                new Date().toISOString(),
  }
}

export function mockPipelineHealth() {
  return [
    { component: 'bronze', status: 'healthy', lag_minutes: 0.8,  record_count: 2847391, last_record_ts: new Date().toISOString() },
    { component: 'silver', status: 'healthy', lag_minutes: 2.1,  record_count: 2841203, last_record_ts: new Date().toISOString() },
    { component: 'gold',   status: 'healthy', lag_minutes: 4.7,  record_count: 48291,   last_record_ts: new Date().toISOString() },
  ]
}

export function mockVolumeTimeseries() {
  return Array.from({ length: 24 }, (_, i) => {
    const d = new Date()
    d.setHours(d.getHours() - (23 - i))
    return {
      hour:        d.getHours() + ':00',
      volume_usd:  Math.round(3e6 + Math.random() * 4e6),
      txn_count:   Math.round(80000 + Math.random() * 60000),
      risk_events: Math.round(20 + Math.random() * 80),
    }
  })
}

export function mockRiskAccounts() {
  const tiers = ['HIGH', 'HIGH', 'HIGH', 'CRITICAL', 'CRITICAL']
  return Array.from({ length: 20 }, (_, i) => ({
    account_id:           `acc_${String(i + 10000).padStart(6, '0')}`,
    risk_tier:            tiers[Math.floor(Math.random() * tiers.length)],
    avg_composite_score:  +(0.5 + Math.random() * 0.5).toFixed(4),
    critical_txn_count:   Math.round(Math.random() * 12),
    high_risk_volume_usd: +(10000 + Math.random() * 200000).toFixed(2),
    last_critical_txn_ts: new Date(Date.now() - Math.random() * 3.6e6).toISOString(),
    assessment_date:      new Date().toISOString().slice(0, 10),
  })).sort((a, b) => b.avg_composite_score - a.avg_composite_score)
}

// API client — tries real API, silently falls back to mock
const BASE = import.meta.env.VITE_API_URL || ''

async function get(path, fallback) {
  try {
    const res = await fetch(`${BASE}/api${path}`, { signal: AbortSignal.timeout(3000) })
    if (!res.ok) throw new Error(res.status)
    return { data: await res.json(), mock: false }
  } catch {
    return { data: fallback(), mock: true }
  }
}

export const api = {
  globalSummary:  () => get('/metrics/summary/global?days=1', mockGlobalSummary),
  pipelineHealth: () => get('/pipeline/health',               mockPipelineHealth),
  riskAccounts:   () => get('/metrics/risk/accounts?min_risk_tier=HIGH&limit=50', mockRiskAccounts),
  volumeTimeseries: () => Promise.resolve({ data: mockVolumeTimeseries(), mock: true }),
}
