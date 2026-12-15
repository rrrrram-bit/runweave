import { NavLink } from 'react-router-dom';
import {
  Activity,
  AlertOctagon,
  CalendarClock,
  Cpu,
  FlaskConical,
  Layers,
  LayoutDashboard,
  ListChecks,
  PanelLeftClose,
  PanelLeftOpen,
  Send,
  X,
  type LucideIcon,
} from 'lucide-react';
import type { Role } from '../../api/types';

export interface NavItem {
  to: string;
  label: string;
  icon: LucideIcon;
  end?: boolean;
}

const WORKSPACE_NAV: NavItem[] = [
  { to: '/app', label: 'Overview', icon: LayoutDashboard, end: true },
  { to: '/jobs', label: 'Jobs', icon: ListChecks },
  { to: '/app/playground', label: 'Playground', icon: FlaskConical },
  { to: '/schedules', label: 'Schedules', icon: CalendarClock },
];

const ADMIN_NAV: NavItem[] = [
  { to: '/admin/overview', label: 'Admin Overview', icon: Activity },
  { to: '/admin/workers', label: 'Workers', icon: Cpu },
  { to: '/admin/dlq', label: 'Dead Letter Queue', icon: AlertOctagon },
  { to: '/admin/outbox', label: 'Outbox', icon: Send },
];

export interface SidebarNavProps {
  role: Role;
  collapsed: boolean;
  onToggleCollapse?: () => void;
  mobileOpen?: boolean;
  onCloseMobile?: () => void;
}

function NavSection({
  title,
  items,
  collapsed,
  onNavigate,
}: {
  title: string;
  items: NavItem[];
  collapsed: boolean;
  onNavigate?: () => void;
}) {
  return (
    <div className="space-y-1">
      {!collapsed && (
        <p className="px-2.5 pb-1 font-mono text-[10px] font-medium uppercase tracking-wider text-text-muted">
          {title}
        </p>
      )}
      {items.map((item) => {
        const Icon = item.icon;
        return (
          <NavLink
            key={item.to}
            to={item.to}
            end={item.end}
            onClick={onNavigate}
            title={collapsed ? item.label : undefined}
            className={({ isActive }) =>
              `flex items-center gap-2.5 rounded-md px-2.5 py-2 text-xs font-medium transition-colors ${
                isActive
                  ? 'border border-sky-200 bg-sky-50 text-sky-700'
                  : 'border border-transparent text-text-secondary hover:bg-hover hover:text-text-primary'
              } ${collapsed ? 'justify-center px-2' : ''}`
            }
          >
            <Icon className="h-4 w-4 shrink-0" aria-hidden={true} />
            {!collapsed && <span className="truncate">{item.label}</span>}
          </NavLink>
        );
      })}
    </div>
  );
}

export function SidebarNav({
  role,
  collapsed,
  onToggleCollapse,
  mobileOpen = false,
  onCloseMobile,
}: SidebarNavProps) {
  const navContent = (isCollapsed: boolean, closeMobile?: () => void) => (
    <div className="flex h-full flex-col justify-between bg-surface">
      <div>
        <div className="flex h-14 items-center justify-between border-b border-border-subtle px-3.5">
          <div className="flex items-center gap-2.5 overflow-hidden">
            <div className="flex h-7 w-7 shrink-0 items-center justify-center rounded-md border border-sky-200 bg-sky-50 text-sky-700">
              <Layers className="h-3.5 w-3.5" aria-hidden="true" />
            </div>
            {!isCollapsed && (
              <span className="font-mono text-sm font-semibold tracking-tight text-text-primary">
                RunWeave
              </span>
            )}
          </div>
          {closeMobile ? (
            <button
              type="button"
              onClick={closeMobile}
              aria-label="Close navigation menu"
              className="rounded p-1 text-text-secondary hover:bg-hover hover:text-text-primary cursor-pointer"
            >
              <X className="h-4 w-4" aria-hidden="true" />
            </button>
          ) : (
            onToggleCollapse && (
              <button
                type="button"
                onClick={onToggleCollapse}
                aria-label={isCollapsed ? 'Expand sidebar' : 'Collapse sidebar'}
                aria-expanded={!isCollapsed}
                className="hidden md:inline-flex rounded p-1 text-text-secondary hover:bg-hover hover:text-text-primary cursor-pointer"
              >
                {isCollapsed ? (
                  <PanelLeftOpen className="h-4 w-4" aria-hidden="true" />
                ) : (
                  <PanelLeftClose className="h-4 w-4" aria-hidden="true" />
                )}
              </button>
            )
          )}
        </div>

        <nav aria-label="Primary navigation" className="space-y-5 p-3">
          <NavSection
            title="Workspace"
            items={WORKSPACE_NAV}
            collapsed={isCollapsed}
            onNavigate={closeMobile}
          />
          {role === 'ADMIN' && (
            <NavSection
              title="Admin Operations"
              items={ADMIN_NAV}
              collapsed={isCollapsed}
              onNavigate={closeMobile}
            />
          )}
        </nav>
      </div>

      {!isCollapsed && (
        <div className="border-t border-border-subtle px-3 py-2.5 font-mono text-[10px] text-text-muted">
          Control Plane · v0.1
        </div>
      )}
    </div>
  );

  return (
    <>
      {/* Desktop / Tablet Rail */}
      <aside
        aria-label="Sidebar rail"
        className={`hidden md:block shrink-0 border-r border-border-subtle bg-surface transition-[width] ${
          collapsed ? 'w-16' : 'w-60'
        }`}
      >
        {navContent(collapsed)}
      </aside>

      {/* Mobile Slide-Over Drawer */}
      {mobileOpen && (
        <div
          className="fixed inset-0 z-50 flex md:hidden bg-stone-950/40 backdrop-blur-[2px]"
          onClick={(event) => {
            if (event.target === event.currentTarget) {
              onCloseMobile?.();
            }
          }}
        >
          <div
            role="dialog"
            aria-modal="true"
            aria-label="Mobile navigation"
            className="h-full w-64 border-r border-border-subtle bg-surface"
          >
            {navContent(false, onCloseMobile)}
          </div>
        </div>
      )}
    </>
  );
}

