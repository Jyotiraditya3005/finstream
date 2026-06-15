export default function StatCard({ label, value, sub, accent = 'accent', icon: Icon, trend }) {
  const colors = {
    accent: 'border-fin-accent/20 bg-fin-accent/5  text-fin-accent',
    green:  'border-fin-green/20  bg-fin-green/5   text-fin-green',
    red:    'border-fin-red/20    bg-fin-red/5     text-fin-red',
    yellow: 'border-fin-yellow/20 bg-fin-yellow/5  text-fin-yellow',
    purple: 'border-fin-purple/20 bg-fin-purple/5  text-fin-purple',
  }
  const iconColor = colors[accent] || colors.accent

  return (
    <div className="bg-fin-surface border border-fin-border rounded-lg p-4
                    hover:border-fin-muted transition-colors duration-200 animate-fade-in">
      <div className="flex items-start justify-between mb-3">
        <span className="text-[11px] font-mono uppercase tracking-widest text-fin-dim">
          {label}
        </span>
        {Icon && (
          <div className={`w-7 h-7 rounded-md border flex items-center justify-center ${iconColor}`}>
            <Icon size={13} />
          </div>
        )}
      </div>
      <div className="ticker text-2xl font-600 text-fin-text leading-none mb-1">
        {value ?? '—'}
      </div>
      {sub && (
        <div className="text-[11px] text-fin-dim mt-1">{sub}</div>
      )}
      {trend != null && (
        <div className={`text-[11px] mt-2 font-mono ${trend >= 0 ? 'text-fin-green' : 'text-fin-red'}`}>
          {trend >= 0 ? '▲' : '▼'} {Math.abs(trend).toFixed(1)}% vs prev hour
        </div>
      )}
    </div>
  )
}
