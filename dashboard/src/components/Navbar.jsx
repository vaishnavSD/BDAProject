import { Link, useLocation } from 'react-router-dom';
import { LayoutDashboard, Bell, BarChart3, Package, Truck, Radio } from 'lucide-react';

const NAV = [
  { to: '/',          label: 'Dashboard',  Icon: LayoutDashboard },
  { to: '/alerts',    label: 'Alerts',     Icon: Bell },
  { to: '/inventory', label: 'Inventory',  Icon: Package },
  { to: '/reports',   label: 'Reports',    Icon: BarChart3 },
  { to: '/suppliers', label: 'Suppliers',  Icon: Truck },
  { to: '/kafka',     label: 'Producer',   Icon: Radio, highlight: true },
];

export default function Navbar({ alertCount = 0, wsConnected = false }) {
  const { pathname } = useLocation();

  return (
    <nav style={{
      position: 'fixed', top: 0, left: 0, right: 0, zIndex: 100,
      background: '#1e293b', borderBottom: '1px solid #334155',
      display: 'flex', alignItems: 'center',
      padding: '0 24px', height: 56,
    }}>
      {/* Brand */}
      <div style={{
        fontWeight: 700, fontSize: 16, color: '#38bdf8',
        marginRight: 32, whiteSpace: 'nowrap',
      }}>
        📦 Smart Inventory
      </div>

      {/* Links */}
      <div style={{ display: 'flex', gap: 2, flex: 1, flexWrap: 'nowrap' }}>
        {NAV.map(({ to, label, Icon, highlight }) => {
          const active = pathname === to || (to !== '/' && pathname.startsWith(to));
          const baseColor = highlight ? '#34d399' : '#38bdf8';
          return (
            <Link key={to} to={to} style={{
              display: 'flex', alignItems: 'center', gap: 5,
              padding: '6px 12px', borderRadius: 6, textDecoration: 'none',
              fontSize: 13, fontWeight: active ? 600 : 400,
              color: active ? baseColor : '#94a3b8',
              background: active ? `${baseColor}18` : 'transparent',
              border: highlight && !active ? '1px solid #334155' : '1px solid transparent',
              transition: 'all 0.15s',
              position: 'relative',
              whiteSpace: 'nowrap',
            }}>
              <Icon size={14} />
              {label}
              {/* Alert badge */}
              {label === 'Alerts' && alertCount > 0 && (
                <span style={{
                  position: 'absolute', top: 2, right: 2,
                  background: '#ef4444', color: '#fff',
                  borderRadius: 999, fontSize: 10, fontWeight: 700,
                  padding: '0 5px', lineHeight: '16px', minWidth: 16,
                  textAlign: 'center',
                }}>{alertCount > 99 ? '99+' : alertCount}</span>
              )}
              {/* Producer live dot */}
              {highlight && (
                <span style={{
                  width: 6, height: 6, borderRadius: '50%',
                  background: '#34d399',
                  boxShadow: '0 0 5px #34d399',
                  display: 'inline-block',
                  animation: 'pulse 2s infinite',
                }} />
              )}
            </Link>
          );
        })}
      </div>

      {/* WS connection status */}
      <div style={{
        display: 'flex', alignItems: 'center', gap: 6,
        fontSize: 12, color: '#64748b', flexShrink: 0,
      }}>
        <span style={{
          width: 7, height: 7, borderRadius: '50%',
          background: wsConnected ? '#22c55e' : '#ef4444',
          display: 'inline-block',
        }} />
        {wsConnected ? 'Live' : 'Offline'}
      </div>

      <style>{`@keyframes pulse { 0%,100%{opacity:1} 50%{opacity:.35} }`}</style>
    </nav>
  );
}
