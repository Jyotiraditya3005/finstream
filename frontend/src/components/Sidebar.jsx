import { NavLink } from 'react-router-dom'
import {
  Activity, BarChart2, ShieldAlert,
  GitBranch, Cpu, Radio,
} from 'lucide-react'

const NAV = [
  { to: '/',        icon: Activity,    label: 'Overview'  },
  { to: '/volume',  icon: BarChart2,   label: 'Volume'    },
  { to: '/risk',    icon: ShieldAlert, label: 'Risk'      },
  { to: '/pipeline',icon: GitBranch,   label: 'Pipeline'  },
]

function LiveDot() {
  return (
    <span className="relative flex h-2 w-2 ml-auto">
      <span className="animate-ping absolute inline-flex h-full w-full rounded-full bg-fin-green opacity-60" />
      <span className="relative inline-flex rounded-full h-2 w-2 bg-fin-green" />
    </span>
  )
}

export default function Sidebar() {
  return (
    <aside className="w-56 shrink-0 flex flex-col border-r border-fin-border bg-fin-surface">
      {/* Logo */}
      <div className="px-5 py-5 border-b border-fin-border">
        <div className="flex items-center gap-2.5">
          <div className="w-7 h-7 rounded bg-fin-accent/10 border border-fin-accent/30
                          flex items-center justify-center">
            <Radio size={14} className="text-fin-accent" />
          </div>
          <div>
            <div className="font-display font-700 text-sm text-fin-text tracking-wide">
              FinStream
            </div>
            <div className="text-[10px] text-fin-dim font-mono uppercase tracking-widest">
              v1.0.0
            </div>
          </div>
        </div>
      </div>

      {/* Live indicator */}
      <div className="px-5 py-3 border-b border-fin-border">
        <div className="flex items-center gap-2 text-[11px] text-fin-dim font-mono">
          <LiveDot />
          <span className="ml-1">LIVE · 10K eps</span>
        </div>
      </div>

      {/* Nav */}
      <nav className="flex-1 px-3 py-4 space-y-0.5">
        {NAV.map(({ to, icon: Icon, label }) => (
          <NavLink
            key={to}
            to={to}
            end={to === '/'}
            className={({ isActive }) =>
              `flex items-center gap-3 px-3 py-2.5 rounded-md text-sm transition-all duration-150 group
               ${isActive
                 ? 'bg-fin-accent/10 text-fin-accent border border-fin-accent/20'
                 : 'text-fin-dim hover:text-fin-text hover:bg-fin-muted border border-transparent'
               }`
            }
          >
            <Icon size={15} />
            <span className="font-display font-500">{label}</span>
          </NavLink>
        ))}
      </nav>

      {/* Footer */}
      <div className="px-5 py-4 border-t border-fin-border">
        <div className="flex items-center gap-2 text-[10px] text-fin-dim font-mono">
          <Cpu size={11} />
          <span>Kafka · Spark · Delta · dbt · Snowflake</span>
        </div>
      </div>
    </aside>
  )
}
