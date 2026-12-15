import { Link } from 'react-router-dom';
import { FileQuestion } from 'lucide-react';
import { Button } from '../../components/ui';

export function NotFoundPage() {
  return (
    <main className="flex min-h-screen items-center justify-center bg-canvas px-4">
      <section className="surface-highlight w-full max-w-md rounded-md border border-border-subtle bg-surface p-6 text-center">
        <div className="mx-auto mb-3 flex h-10 w-10 items-center justify-center rounded-md border border-border-subtle bg-hover text-text-secondary">
          <FileQuestion className="h-5 w-5" aria-hidden="true" />
        </div>
        <p className="font-mono text-xs text-text-muted">404 NOT FOUND</p>
        <h1 className="mt-1 text-lg font-semibold text-text-primary">Route Not Found</h1>
        <p className="mt-2 text-xs text-text-secondary">
          The requested RunWeave control plane route does not exist.
        </p>
        <div className="mt-5 flex justify-center gap-2">
          <Link to="/app">
            <Button variant="secondary" size="sm">
              Dashboard
            </Button>
          </Link>
          <Link to="/login">
            <Button variant="ghost" size="sm">
              Sign in
            </Button>
          </Link>
        </div>
      </section>
    </main>
  );
}

