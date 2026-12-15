import React, { useState } from 'react';
import { Link, useNavigate } from 'react-router-dom';
import { Layers } from 'lucide-react';
import { ApiProblemError } from '../api/client';
import { Button, ErrorBanner, FormField } from '../components/ui';
import { useAuth } from './AuthContext';

export function RegisterPage() {
  const { register } = useAuth();
  const navigate = useNavigate();

  const [fullName, setFullName] = useState('');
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
      await register({
        fullName: fullName.trim(),
        email: email.trim(),
        password,
      });
      navigate('/login', { replace: true });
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
    <main className="flex min-h-screen flex-col items-center justify-center bg-canvas px-4 py-8">
      <div className="mb-4 w-full max-w-md">
        <Link
          to="/"
          className="inline-flex items-center gap-1.5 text-xs font-medium text-text-secondary hover:text-text-primary"
        >
          ← Back to RunWeave
        </Link>
      </div>
      <section className="surface-highlight w-full max-w-md rounded-lg border border-border-subtle bg-surface p-6">
        <div className="flex items-center gap-2.5">
          <div className="flex h-8 w-8 items-center justify-center rounded-md border border-sky-200 bg-sky-50 text-sky-700">
            <Layers className="h-4 w-4" aria-hidden="true" />
          </div>
          <span className="font-mono text-base font-semibold text-text-primary">RunWeave</span>
        </div>

        <h1 className="mt-5 text-lg font-semibold text-text-primary">Create Operator Account</h1>
        <p className="mt-1 text-xs text-text-secondary">
          New accounts are provisioned with the <code className="font-mono">USER</code> role.
        </p>

        <form onSubmit={handleSubmit} className="mt-5 space-y-4" noValidate>
          {error !== null && <ErrorBanner error={error} />}

          <FormField
            label="Full Name"
            type="text"
            name="fullName"
            autoComplete="name"
            required
            placeholder="Ada Lovelace"
            value={fullName}
            onChange={(e) => setFullName(e.target.value)}
            error={fieldErrors.fullName}
          />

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
            autoComplete="new-password"
            required
            hint="Minimum 8 characters"
            placeholder="Create a strong password"
            value={password}
            onChange={(e) => setPassword(e.target.value)}
            error={fieldErrors.password}
          />

          <Button type="submit" variant="primary" className="w-full" isLoading={submitting}>
            Register
          </Button>
        </form>

        <p className="mt-5 border-t border-border-subtle pt-4 text-xs text-text-secondary">
          Already registered?{' '}
          <Link to="/login" className="font-medium text-accent-primary hover:underline">
            Sign in
          </Link>
        </p>
      </section>
    </main>
  );
}

