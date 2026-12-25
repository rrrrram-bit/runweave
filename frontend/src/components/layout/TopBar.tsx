import { useQuery } from '@tanstack/react-query';
import { LogOut, Menu } from 'lucide-react';
import { fetchPublicHealth } from '../../api/dashboard';
import { useAuth } from '../../auth/AuthContext';
import { Button, StatusBadge } from '../ui';

export interface TopBarProps {
  onOpenMobileMenu: () => void;
}

export function TopBar({ onOpenMobileMenu }: TopBarProps) {
  const { user, logout } = useAuth();

  const healthQuery = useQuery({
    queryKey: ['actuator', 'health', 'public'],
    queryFn: ({ signal }) => fetchPublicHealth(signal),
    refetchInterval: 30_000,
    retry: false,
    staleTime: 15_000,
  });

  const healthStatus = healthQuery.isLoading
    ? 'CHECKING'
    : healthQuery.isError
      ? 'DOWN'
      : (healthQuery.data?.status ?? 'UNKNOWN');

  return (
    <header className="flex h-14 shrink-0 items-center justify-between gap-3 border-b border-border-subtle bg-surface px-4 sm:px-6">
      <div className="flex items-center gap-3">
        <button
          type="button"
          onClick={onOpenMobileMenu}
          aria-label="Open navigation menu"
          className="inline-flex rounded p-1.5 text-text-secondary hover:bg-hover hover:text-text-primary md:hidden cursor-pointer"
        >
          <Menu className="h-4 w-4" aria-hidden="true" />
        </button>

        <div className="flex items-center gap-2 text-xs">
          <span className="text-text-muted">System</span>
          <StatusBadge status={healthStatus} />
        </div>
      </div>

      {user && (
        <div className="flex items-center gap-3">
          <div className="hidden sm:flex items-center gap-2 text-xs">
            <span className="font-mono text-text-secondary">{user.email}</span>
          </div>
          <span
            data-testid="topbar-role-badge"
            className={`rounded-md border px-2 py-0.5 font-mono text-[10px] font-semibold uppercase tracking-wider ${
              user.role === 'ADMIN'
                ? 'border-indigo-200 bg-indigo-50 text-indigo-700'
                : user.role === 'DEMO'
                  ? 'border-amber-200 bg-amber-50 text-amber-800'
                  : 'border-border-subtle bg-canvas text-text-secondary'
            }`}
          >
            {user.role}
          </span>
          <Button
            variant="ghost"
            size="sm"
            onClick={() => {
              void logout();
            }}
            aria-label="Sign out"
          >
            <LogOut className="h-3.5 w-3.5" aria-hidden="true" />
            <span className="hidden sm:inline">Logout</span>
          </Button>
        </div>
      )}
    </header>
  );
}

