import { Link } from 'react-router-dom';
import { ShieldAlert } from 'lucide-react';
import { Button } from '../../components/ui';

export function ForbiddenPage() {
  return (
    <main className="flex min-h-screen items-center justify-center bg-canvas px-4">
      <section className="surface-highlight w-full max-w-md rounded-md border border-border-subtle bg-surface p-6 text-center">
        <div className="mx-auto mb-3 flex h-10 w-10 items-center justify-center rounded-md border border-status-danger/40 bg-status-danger/10 text-status-danger">
          <ShieldAlert className="h-5 w-5" aria-hidden="true" />
        </div>
        <p className="font-mono text-xs text-status-danger">403 FORBIDDEN</p>
        <h1 className="mt-1 text-lg font-semibold text-text-primary">Access Restricted</h1>
        <p className="mt-2 text-xs text-text-secondary">
          Your account does not have the required <code className="font-mono">ADMIN</code> role
          to view this operations view.
        </p>
        <div className="mt-5 flex justify-center">
          <Link to="/app">
            <Button variant="secondary" size="sm">
              Return to Dashboard
            </Button>
          </Link>
        </div>
      </section>
    </main>
  );
}

