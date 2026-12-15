import React, { useState } from 'react';
import { Link, useLocation, useNavigate } from 'react-router-dom';
import { Layers, Sparkles } from 'lucide-react';
import { ApiProblemError } from '../api/client';
import { Button, ErrorBanner, FormField } from '../components/ui';
import { TopologyPreview } from '../components/recruiter/TopologyPreview';
import { useAuth } from './AuthContext';

const TECH_BADGES = [
  'Java 21 Virtual Threads',
  'Redis Priority Queue',
  'PostgreSQL',
  'Idempotent Execution',
] as const;

export function LoginPage() {
  const { login } = useAuth();
  const navigate = useNavigate();
  const location = useLocation();
  const fromPath =
    (location.state as { from?: { pathname?: string; search?: string } } | null)?.from?.pathname
      ? `${(location.state as { from: { pathname: string; search?: string } }).from.pathname}${
          (location.state as { from: { search?: string } }).from.search ?? ''
        }`
      : '/app';

  const demoEmail =
    typeof import.meta.env.VITE_DEMO_EMAIL === 'string'
      ? import.meta.env.VITE_DEMO_EMAIL.trim()
      : '';

  const [email, setEmail] = useState('');
  const [password, setPassword] = useState('');
  const [submitting, setSubmitting] = useState(false);
  const [error, setError] = useState<unknown>(null);
  const [fieldErrors, setFieldErrors] = useState<Record<string, string>>({});

  const handleSubmit = async (event: React.FormEvent) => {
    event.preventDefault();
    setError(null);
    setFieldErrors({});
    setSubmitting(true);

    try {
      await login({ email: email.trim(), password });
      navigate(fromPath, { replace: true });
    } catch (err) {
      setError(err);
      if (err instanceof ApiProblemError && err.validationErrors) {
        setFieldErrors(err.validationErrors);
      }
    } finally {
      setSubmitting(false);
    }
  };

  return (
    <main className="min-h-screen bg-canvas px-4 py-8 sm:px-6 lg:px-8">
      <div className="mx-auto mb-4 max-w-6xl">
        <Link
          to="/"
          className="inline-flex items-center gap-1.5 text-xs font-medium text-text-secondary hover:text-text-primary"
        >
          ← Back to RunWeave
        </Link>
      </div>
      <div className="mx-auto grid max-w-6xl grid-cols-1 gap-6 lg:grid-cols-12 lg:items-stretch">
        {/* Left Panel: Brand & Authentication */}
        <section className="surface-highlight flex flex-col justify-between rounded-lg border border-border-subtle bg-surface p-6 lg:col-span-5">
          <div>
            <div className="flex items-center gap-2.5">
              <div className="flex h-8 w-8 items-center justify-center rounded-md border border-sky-200 bg-sky-50 text-sky-700">
                <Layers className="h-4 w-4" aria-hidden="true" />
              </div>
              <span className="font-mono text-base font-semibold tracking-tight text-text-primary">
                RunWeave
              </span>
            </div>

            <h1 className="mt-5 text-xl font-semibold tracking-tight text-text-primary">
              Distributed Job Orchestration Control Plane
            </h1>
            <p className="mt-2 text-xs leading-relaxed text-text-secondary">
              Transactional outbox dispatch, monotonic PostgreSQL lease fencing, SSRF-hardened
              webhook execution, and real-time operational observability.
            </p>

            <div className="mt-4 flex flex-wrap gap-1.5" aria-label="Platform technologies">
              {TECH_BADGES.map((badge) => (
                <span
                  key={badge}
                  className="rounded border border-border-subtle bg-canvas px-2 py-0.5 font-mono text-[11px] text-text-secondary"
                >
                  {badge}
                </span>
              ))}
            </div>

            <form onSubmit={handleSubmit} className="mt-6 space-y-4" noValidate>
              {error !== null && <ErrorBanner error={error} />}

              <FormField
                label="Email"
                type="email"
                name="email"
                autoComplete="email"
                required
                placeholder="operator@runweave.io"
                value={email}
                onChange={(e) => setEmail(e.target.value)}
                error={fieldErrors.email}
              />

              <FormField
                label="Password"
                type="password"
                name="password"
                autoComplete="current-password"
                required
                placeholder="Enter your password"
                value={password}
                onChange={(e) => setPassword(e.target.value)}
                error={fieldErrors.password}
              />

              {demoEmail.length > 0 && (
                <div className="flex items-center justify-between rounded border border-border-subtle bg-canvas px-3 py-2 text-xs">
                  <span className="text-text-secondary">Recruiter email helper</span>
                  <Button
                    variant="ghost"
                    size="sm"
                    onClick={() => setEmail(demoEmail)}
                  >
                    <Sparkles className="h-3.5 w-3.5 text-accent-primary" aria-hidden="true" />
                    Fill Demo Email
                  </Button>
                </div>
              )}

              <Button
                type="submit"
                variant="primary"
                className="w-full"
                isLoading={submitting}
              >
                Sign in
              </Button>
            </form>
          </div>

          <p className="mt-6 border-t border-border-subtle pt-4 text-xs text-text-secondary">
            Need an account?{' '}
            <Link to="/register" className="font-medium text-accent-primary hover:underline">
              Create operator account
            </Link>
          </p>
        </section>

        {/* Right Panel: Interactive Pipeline Topology Preview */}
        <div className="lg:col-span-7 flex">
          <TopologyPreview />
        </div>
      </div>
    </main>
  );
}

