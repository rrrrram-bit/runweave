import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { render, screen, waitFor, within } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { http, HttpResponse } from 'msw';
import { MemoryRouter } from 'react-router-dom';
import { describe, expect, it } from 'vitest';
import { AppRoutes } from '../App';
import { REFRESH_TOKEN_STORAGE_KEY } from '../api/client';
import type { JobResponse, SpringPage } from '../api/types';
import { AuthProvider } from '../auth/AuthContext';
import { ToastProvider } from '../components/ui';
import { createDeferred, server, USER_PROFILE } from './mswHandlers';

function makeJob(overrides: Partial<JobResponse> = {}): JobResponse {
  return {
    id: 'aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa',
    scheduleId: null,
    name: 'orders-sync-job',
    jobType: 'DATA_SYNC',
    priority: 'HIGH',
    status: 'QUEUED',
    scheduleType: 'IMMEDIATE',
    scheduledAt: null,
    nextRunAt: null,
    maxRetries: 3,
    retryCount: 1,
    timeoutMs: 300000,
    idempotencyKey: null,
    payload: { source: 'orders-db', destination: 'warehouse' },
    createdAt: '2026-12-10T10:00:00Z',
    updatedAt: '2026-12-10T10:00:00Z',
    ...overrides,
  };
}

function makeSpringPage(
  content: JobResponse[],
  number = 0,
  totalElements = content.length,
  totalPages = content.length === 0 ? 0 : 1,
  last = true,
): SpringPage<JobResponse> {
  return {
    content,
    number,
    size: 20,
    totalElements,
    totalPages,
    first: number === 0,
    last,
    empty: content.length === 0,
  };
}

function renderJobsPage() {
  window.sessionStorage.setItem(REFRESH_TOKEN_STORAGE_KEY, 'refresh-jobs');
  server.use(
    http.post('/api/v1/auth/refresh', () =>
      HttpResponse.json({
        accessToken: 'access-jobs',
        refreshToken: 'refresh-jobs-2',
        tokenType: 'Bearer',
        expiresInSeconds: 900,
        user: USER_PROFILE,
      }),
    ),
    http.get('/api/v1/auth/me', () => HttpResponse.json(USER_PROFILE)),
  );

  const queryClient = new QueryClient({
    defaultOptions: { queries: { retry: false, refetchOnWindowFocus: false } },
  });

  return render(
    <QueryClientProvider client={queryClient}>
      <MemoryRouter initialEntries={['/jobs']}>
        <ToastProvider>
          <AuthProvider>
            <AppRoutes />
          </AuthProvider>
        </ToastProvider>
      </MemoryRouter>
    </QueryClientProvider>,
  );
}

describe('Jobs List Page (/jobs)', () => {
  it('1, 2, 3 & 7. shows loading state, renders columns, and manual refresh refetches', async () => {
    const user = userEvent.setup();
    const deferred = createDeferred<Response>();
    let fetchCount = 0;

    server.use(
      http.get('/api/v1/jobs', () => {
        fetchCount += 1;
        if (fetchCount === 1) {
          return deferred.promise;
        }
        return HttpResponse.json(
          makeSpringPage([makeJob({ name: 'refreshed-job', status: 'COMPLETED' })]),
        );
      }),
    );

    renderJobsPage();
    expect(await screen.findByText('Loading jobs...')).toBeInTheDocument();

    deferred.resolve(HttpResponse.json(makeSpringPage([makeJob()])));

    expect(await screen.findByRole('link', { name: 'orders-sync-job' })).toBeInTheDocument();
    const table = within(screen.getByRole('table'));
    expect(table.getByText('DATA_SYNC')).toBeInTheDocument();
    expect(table.getByText('HIGH')).toBeInTheDocument();
    expect(table.getByText('1 / 3')).toBeInTheDocument();
    expect(table.getByRole('button', { name: 'Cancel' })).toBeInTheDocument();

    await user.click(screen.getByRole('button', { name: /refresh/i }));
    expect(await screen.findByRole('link', { name: 'refreshed-job' })).toBeInTheDocument();
    expect(fetchCount).toBe(2);
  });

  it('4, 5 & 6. filters by status/priority/jobType, resets page to 0 on filter change, and paginates page 0 -> 1', async () => {
    const user = userEvent.setup();
    const requests: string[] = [];

    server.use(
      http.get('/api/v1/jobs', ({ request }) => {
        const url = new URL(request.url);
        requests.push(url.search);
        const page = Number(url.searchParams.get('page') ?? '0');
        if (page === 1) {
          return HttpResponse.json(
            makeSpringPage([makeJob({ id: 'job-p1', name: 'page-1-job' })], 1, 21, 2, true),
          );
        }
        return HttpResponse.json(
          makeSpringPage([makeJob({ id: 'job-p0', name: 'page-0-job' })], 0, 21, 2, false),
        );
      }),
    );

    renderJobsPage();
    expect(await screen.findByRole('link', { name: 'page-0-job' })).toBeInTheDocument();

    // Paginate to page 1
    await user.click(screen.getByRole('button', { name: /next page/i }));
    expect(await screen.findByRole('link', { name: 'page-1-job' })).toBeInTheDocument();
    expect(requests.at(-1)).toContain('page=1');

    // Changing any filter resets page to 0
    await user.selectOptions(screen.getByLabelText('Status'), 'DEAD_LETTER');
    await waitFor(() => expect(requests.at(-1)).toContain('page=0'));
    expect(requests.at(-1)).toContain('status=DEAD_LETTER');

    await user.selectOptions(screen.getByLabelText('Priority'), 'CRITICAL');
    await waitFor(() => expect(requests.at(-1)).toContain('priority=CRITICAL'));

    await user.selectOptions(screen.getByLabelText('Job Type'), 'HTTP_WEBHOOK');
    await waitFor(() => expect(requests.at(-1)).toContain('jobType=HTTP_WEBHOOK'));
  });

  it('8 & 9. distinguishes empty account state from filtered empty state and supports Clear Filters', async () => {
    const user = userEvent.setup();
    server.use(
      http.get('/api/v1/jobs', () => HttpResponse.json(makeSpringPage([]))),
    );

    renderJobsPage();
    expect(await screen.findByText('No jobs yet')).toBeInTheDocument();

    await user.selectOptions(screen.getByLabelText('Status'), 'COMPLETED');
    expect(await screen.findByText('No matching jobs')).toBeInTheDocument();

    const clearButtons = screen.getAllByRole('button', { name: /clear filters/i });
    await user.click(clearButtons[0]!);
    expect(await screen.findByText('No jobs yet')).toBeInTheDocument();
  });

  it('10. renders RFC 7807 ErrorBanner on API failure', async () => {
    server.use(
      http.get('/api/v1/jobs', () =>
        HttpResponse.json(
          {
            type: 'https://runweave.io/errors/internal-error',
            title: 'Internal Server Error',
            status: 500,
            detail: 'Jobs query failed',
          },
          { status: 500 },
        ),
      ),
    );

    renderJobsPage();
    expect(await screen.findByText('Jobs query failed')).toBeInTheDocument();
  });
});

