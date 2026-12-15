import fs from 'node:fs';
import path from 'node:path';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { render, screen } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { http, HttpResponse } from 'msw';
import { MemoryRouter } from 'react-router-dom';
import { describe, expect, it } from 'vitest';
import { AppRoutes } from '../App';
import { REFRESH_TOKEN_STORAGE_KEY } from '../api/client';
import type { UserProfileResponse } from '../api/types';
import { AuthProvider } from '../auth/AuthContext';
import { TopologyPreview } from '../components/recruiter/TopologyPreview';
import { Modal, ToastProvider } from '../components/ui';
import { ADMIN_PROFILE, server, USER_PROFILE } from './mswHandlers';

function renderWithAuth(profile: UserProfileResponse, initialEntries: string[]) {
  window.sessionStorage.setItem(REFRESH_TOKEN_STORAGE_KEY, 'refresh-valid');
  server.use(
    http.post('/api/v1/auth/refresh', () =>
      HttpResponse.json({
        accessToken: `access-${profile.role}`,
        refreshToken: 'refresh-next',
        tokenType: 'Bearer',
        expiresInSeconds: 900,
        user: profile,
      }),
    ),
    http.get('/api/v1/auth/me', () => HttpResponse.json(profile)),
  );

  const queryClient = new QueryClient({
    defaultOptions: {
      queries: {
        retry: false,
        refetchOnWindowFocus: false,
      },
    },
  });
  return render(
    <QueryClientProvider client={queryClient}>
      <MemoryRouter initialEntries={initialEntries}>
        <ToastProvider>
          <AuthProvider>
            <AppRoutes />
          </AuthProvider>
        </ToastProvider>
      </MemoryRouter>
    </QueryClientProvider>,
  );
}

describe('Routing, Role Isolation, UI Accessibility, Dashboard & Topology Preview', () => {
  it('26 & 27. USER cannot see ADMIN navigation and is redirected to /forbidden on ADMIN routes', async () => {
    renderWithAuth(USER_PROFILE, ['/admin/dlq']);

    expect(await screen.findByText('403 FORBIDDEN')).toBeInTheDocument();
    expect(screen.queryByText('Admin Operations')).not.toBeInTheDocument();
    expect(screen.queryByRole('link', { name: 'Workers' })).not.toBeInTheDocument();
  });

  it('28 & 34. ADMIN sees all permitted navigation and queries ADMIN dashboard summary', async () => {
    let adminSummaryCalled = false;
    server.use(
      http.get('/api/v1/admin/dashboard/summary', () => {
        adminSummaryCalled = true;
        return HttpResponse.json({
          totalJobs: 42,
          jobCountsByStatus: {
            PENDING: 2,
            QUEUED: 5,
            RUNNING: 3,
            RETRY_SCHEDULED: 1,
            COMPLETED: 28,
            DEAD_LETTER: 2,
            CANCELLED: 1,
          },
          activeSchedules: 6,
          workers: {
            activeWorkers: 2,
            drainingWorkers: 1,
            offlineWorkers: 1,
            activeWorkerCapacity: 100,
            activeWorkerJobs: 3,
            availableCapacity: 97,
            drainingWorkerJobs: 1,
            offlineWorkerJobs: 0,
          },
          outbox: {
            countsByStatus: { PENDING: 2, PROCESSING: 1, PUBLISHED: 38, FAILED: 1 },
            oldestPendingAgeSeconds: 4,
          },
          unresolvedDlqCount: 2,
        });
      }),
    );

    renderWithAuth(ADMIN_PROFILE, ['/app']);

    expect(await screen.findByText('System Operations Summary')).toBeInTheDocument();
    expect(await screen.findByText('42')).toBeInTheDocument();
    expect(screen.getByText('97')).toBeInTheDocument();
    expect(screen.getByRole('link', { name: 'Workers' })).toBeInTheDocument();
    expect(screen.getByRole('link', { name: 'Dead Letter Queue' })).toBeInTheDocument();
    expect(screen.getByRole('link', { name: 'Outbox' })).toBeInTheDocument();
    expect(adminSummaryCalled).toBe(true);
  });

  it('29. unknown path renders NotFoundPage', async () => {
    renderWithAuth(USER_PROFILE, ['/does-not-exist']);
    expect(await screen.findByText('404 NOT FOUND')).toBeInTheDocument();
  });

  it('30. supports responsive sidebar collapse toggle and mobile drawer open/close', async () => {
    const user = userEvent.setup();
    renderWithAuth(USER_PROFILE, ['/app']);
    expect(await screen.findByText('Workspace Dashboard')).toBeInTheDocument();

    const collapseBtn = screen.getByRole('button', { name: /collapse sidebar/i });
    await user.click(collapseBtn);
    expect(screen.getByRole('button', { name: /expand sidebar/i })).toHaveAttribute(
      'aria-expanded',
      'false',
    );

    await user.click(screen.getByRole('button', { name: /open navigation menu/i }));
    expect(screen.getByRole('dialog', { name: /mobile navigation/i })).toBeInTheDocument();
    await user.keyboard('{Escape}');
    expect(screen.queryByRole('dialog', { name: /mobile navigation/i })).not.toBeInTheDocument();
  });

  it('31. Modal supports keyboard Escape closing and accessible dialog semantics', async () => {
    const user = userEvent.setup();
    let closed = false;
    render(
      <Modal
        open={true}
        title="Confirm Action"
        description="Keyboard accessible dialog"
        onClose={() => {
          closed = true;
        }}
      >
        <p>Modal content</p>
      </Modal>,
    );

    expect(screen.getByRole('dialog', { name: 'Confirm Action' })).toHaveAttribute(
      'aria-modal',
      'true',
    );
    await user.keyboard('{Escape}');
    expect(closed).toBe(true);
  });

  it('32. defines prefers-reduced-motion rules in CSS', () => {
    const css = fs.readFileSync(path.resolve(process.cwd(), 'src/index.css'), 'utf-8');
    expect(css).toContain('@media (prefers-reduced-motion: reduce)');
    expect(css).toContain('animation: none !important');
  });

  it('33 & 35. USER queries USER summary endpoint and handles empty and error states', async () => {
    let userSummaryCalled = false;
    server.use(
      http.get('/api/v1/dashboard/summary', () => {
        userSummaryCalled = true;
        return HttpResponse.json({
          totalJobs: 0,
          jobCountsByStatus: {
            PENDING: 0,
            QUEUED: 0,
            RUNNING: 0,
            RETRY_SCHEDULED: 0,
            COMPLETED: 0,
            DEAD_LETTER: 0,
            CANCELLED: 0,
          },
          activeSchedules: 0,
          totalSchedules: 0,
        });
      }),
    );

    renderWithAuth(USER_PROFILE, ['/app']);
    expect(await screen.findByText('No jobs or schedules yet')).toBeInTheDocument();
    expect(userSummaryCalled).toBe(true);

    // Error state with retry
    server.use(
      http.get('/api/v1/dashboard/summary', () =>
        HttpResponse.json(
          { status: 500, title: 'Internal Server Error', detail: 'Database timeout' },
          { status: 500 },
        ),
      ),
    );

    const user = userEvent.setup();
    await user.click(screen.getByRole('button', { name: /refresh/i }));
    expect(await screen.findByText('Database timeout')).toBeInTheDocument();
  });

  it('36, 37, 38, 39 & 40. Recruiter TopologyPreview simulates crash/failover/reset via keyboard with zero API calls', async () => {
    const user = userEvent.setup();
    let backendMutated = false;
    server.use(
      http.all('/api/v1/workers*', () => {
        backendMutated = true;
        return HttpResponse.json({});
      }),
      http.all('/api/v1/jobs*', () => {
        backendMutated = true;
        return HttpResponse.json({});
      }),
    );

    render(<TopologyPreview />);

    const crashBtn = screen.getByRole('button', { name: /simulate worker crash/i });
    const resetBtn = screen.getByRole('button', { name: /reset/i });

    expect(screen.getByTestId('topology-worker-02')).toHaveTextContent('ACTIVE');
    expect(resetBtn).toBeDisabled();

    // Keyboard activation (Enter)
    crashBtn.focus();
    await user.keyboard('{Enter}');

    expect(screen.getByTestId('topology-worker-02')).toHaveTextContent('OFFLINE');
    expect(screen.getByTestId('topology-worker-03')).toHaveTextContent('FAILOVER TARGET');
    expect(screen.getByTestId('topology-trace')).toHaveTextContent('worker-03 claimed (epoch 16)');
    expect(resetBtn).toBeEnabled();

    // Reset via keyboard
    resetBtn.focus();
    await user.keyboard('{Enter}');

    expect(screen.getByTestId('topology-worker-02')).toHaveTextContent('ACTIVE');
    expect(screen.getByTestId('topology-worker-03')).not.toHaveTextContent('FAILOVER TARGET');
    expect(backendMutated).toBe(false);
  });
});

