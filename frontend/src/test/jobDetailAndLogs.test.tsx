import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { render, screen, waitFor } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { http, HttpResponse } from 'msw';
import { MemoryRouter } from 'react-router-dom';
import { describe, expect, it, vi } from 'vitest';
import { AppRoutes } from '../App';
import { REFRESH_TOKEN_STORAGE_KEY } from '../api/client';
import type { JobExecutionsPage, JobLogsPage, JobResponse, JobStatus } from '../api/types';
import { AuthProvider } from '../auth/AuthContext';
import { ToastProvider } from '../components/ui';
import { createDeferred, server, USER_PROFILE } from './mswHandlers';

const JOB_ID = '11111111-2222-3333-4444-555555555555';
const EXEC_ID = '99999999-8888-7777-6666-555555555555';

function makeDetailJob(status: JobStatus = 'QUEUED'): JobResponse {
  return {
    id: JOB_ID,
    scheduleId: null,
    name: 'webhook-dispatch',
    jobType: 'HTTP_WEBHOOK',
    priority: 'HIGH',
    status,
    scheduleType: 'IMMEDIATE',
    scheduledAt: null,
    nextRunAt: null,
    maxRetries: 3,
    retryCount: 1,
    timeoutMs: 30000,
    idempotencyKey: 'idem-123',
    payload: { url: 'https://example.com/hook', method: 'POST' },
    createdAt: '2026-12-10T10:00:00Z',
    updatedAt: '2026-12-10T10:05:00Z',
  };
}

function renderRoute(initialEntry: string) {
  window.sessionStorage.setItem(REFRESH_TOKEN_STORAGE_KEY, 'refresh-detail');
  server.use(
    http.post('/api/v1/auth/refresh', () =>
      HttpResponse.json({
        accessToken: 'access-detail',
        refreshToken: 'refresh-detail-2',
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
      <MemoryRouter initialEntries={[initialEntry]}>
        <ToastProvider>
          <AuthProvider>
            <AppRoutes />
          </AuthProvider>
        </ToastProvider>
      </MemoryRouter>
    </QueryClientProvider>,
  );
}

describe('Job Detail Page (/jobs/:jobId)', () => {
  it('renders job metadata, formatted JSON payload, copy actions, and paginated executions', async () => {
    const user = userEvent.setup();
    const writeText = vi.fn().mockResolvedValue(undefined);
    Object.defineProperty(navigator, 'clipboard', {
      value: { writeText },
      configurable: true,
    });

    server.use(
      http.get(`/api/v1/jobs/${JOB_ID}`, () => HttpResponse.json(makeDetailJob('COMPLETED'))),
      http.get(`/api/v1/jobs/${JOB_ID}/executions`, ({ request }) => {
        const page = Number(new URL(request.url).searchParams.get('page') ?? '0');
        const body: JobExecutionsPage = {
          executions: [
            {
              id: page === 0 ? EXEC_ID : 'exec-page-1',
              jobId: JOB_ID,
              workerId: 'worker-node-1',
              attemptNumber: page === 0 ? 2 : 1,
              status: page === 0 ? 'COMPLETED' : 'FAILED',
              startedAt: '2026-12-10T10:01:00Z',
              finishedAt: '2026-12-10T10:01:02Z',
              durationMs: 2000,
              errorMessage: page === 0 ? null : '502 Bad Gateway',
              resultSummary: null,
            },
          ],
          page,
          size: 20,
          totalElements: 21,
          totalPages: 2,
          hasNext: page === 0,
        };
        return HttpResponse.json(body);
      }),
    );

    renderRoute(`/jobs/${JOB_ID}`);

    expect(await screen.findByRole('heading', { name: 'webhook-dispatch' })).toBeInTheDocument();
    expect(screen.getByText('HTTP_WEBHOOK')).toBeInTheDocument();
    expect(screen.getByText('idem-123')).toBeInTheDocument();
    expect(screen.getByText(/"url": "https:\/\/example\.com\/hook"/)).toBeInTheDocument();
    expect(screen.getByRole('link', { name: EXEC_ID })).toBeInTheDocument();
    expect(screen.getByText('#2')).toBeInTheDocument();

    await user.click(screen.getByRole('button', { name: /copy id/i }));
    expect(writeText).toHaveBeenCalledWith(JOB_ID);

    await user.click(screen.getByRole('button', { name: /copy json/i }));
    expect(writeText).toHaveBeenCalledWith(
      JSON.stringify({ url: 'https://example.com/hook', method: 'POST' }, null, 2),
    );

    // Execution history pagination
    await user.click(screen.getByRole('button', { name: /next page/i }));
    expect(await screen.findByRole('link', { name: 'exec-page-1' })).toBeInTheDocument();
    expect(screen.getByText('502 Bad Gateway')).toBeInTheDocument();
  });

  it.each<[JobStatus, boolean]>([
    ['PENDING', true],
    ['QUEUED', true],
    ['RETRY_SCHEDULED', true],
    ['RUNNING', false],
    ['COMPLETED', false],
    ['DEAD_LETTER', false],
    ['CANCELLED', false],
  ])('shows Cancel Job button for status %s => %s', async (status, expectedVisible) => {
    server.use(
      http.get(`/api/v1/jobs/${JOB_ID}`, () => HttpResponse.json(makeDetailJob(status))),
      http.get(`/api/v1/jobs/${JOB_ID}/executions`, () =>
        HttpResponse.json({
          executions: [],
          page: 0,
          size: 20,
          totalElements: 0,
          totalPages: 0,
          hasNext: false,
        }),
      ),
    );

    renderRoute(`/jobs/${JOB_ID}`);
    expect(await screen.findByRole('heading', { name: 'webhook-dispatch' })).toBeInTheDocument();

    const cancelBtn = screen.queryByRole('button', { name: /cancel job/i });
    if (expectedVisible) {
      expect(cancelBtn).toBeInTheDocument();
    } else {
      expect(cancelBtn).not.toBeInTheDocument();
    }
  });

  it('opens confirmation modal, calls cancel endpoint, shows toast, and handles cancellation error', async () => {
    const user = userEvent.setup();
    let shouldFail = true;

    server.use(
      http.get(`/api/v1/jobs/${JOB_ID}`, () => HttpResponse.json(makeDetailJob('QUEUED'))),
      http.get(`/api/v1/jobs/${JOB_ID}/executions`, () =>
        HttpResponse.json({
          executions: [],
          page: 0,
          size: 20,
          totalElements: 0,
          totalPages: 0,
          hasNext: false,
        }),
      ),
      http.post(`/api/v1/jobs/${JOB_ID}/cancel`, () => {
        if (shouldFail) {
          return HttpResponse.json(
            {
              type: 'https://runweave.io/errors/conflict',
              title: 'Conflict',
              status: 409,
              detail: 'Cannot cancel job in status: RUNNING',
            },
            { status: 409 },
          );
        }
        return HttpResponse.json(makeDetailJob('CANCELLED'));
      }),
    );

    renderRoute(`/jobs/${JOB_ID}`);
    await user.click(await screen.findByRole('button', { name: /cancel job/i }));
    expect(screen.getByRole('dialog', { name: 'Cancel Job' })).toBeInTheDocument();

    // Error state inside modal
    await user.click(screen.getByRole('button', { name: /confirm cancel/i }));
    expect(await screen.findByText('Cannot cancel job in status: RUNNING')).toBeInTheDocument();

    // Successful cancellation
    shouldFail = false;
    await user.click(screen.getByRole('button', { name: /confirm cancel/i }));
    expect(await screen.findByText('Job cancelled')).toBeInTheDocument();
    await waitFor(() =>
      expect(screen.queryByRole('dialog', { name: 'Cancel Job' })).not.toBeInTheDocument(),
    );
  });
});

describe('Execution Logs Page (/executions/:executionId/logs)', () => {
  it('1, 2, 3, 4 & 5. fetches afterId=0, advances via nextCursor without re-fetching prior pages, stops on non-advancing cursor, and renders metadata', async () => {
    const user = userEvent.setup();
    const afterIds: number[] = [];

    server.use(
      http.get(`/api/v1/executions/${EXEC_ID}/logs`, ({ request }) => {
        const afterId = Number(new URL(request.url).searchParams.get('afterId') ?? '0');
        afterIds.push(afterId);
        if (afterId === 0) {
          const page1: JobLogsPage = {
            executionId: EXEC_ID,
            logs: [
              {
                id: 10,
                level: 'INFO',
                message: 'Claimed execution attempt 1',
                metadata: { attemptNumber: 1, source: 'orders-db' },
                loggedAt: '2026-12-10T10:01:00Z',
              },
            ],
            nextCursor: 10,
          };
          return HttpResponse.json(page1);
        }
        const page2: JobLogsPage = {
          executionId: EXEC_ID,
          logs: [
            {
              id: 25,
              level: 'WARN',
              message: 'Completed with warnings',
              metadata: null,
              loggedAt: '2026-12-10T10:01:05Z',
            },
          ],
          nextCursor: 25,
        };
        return HttpResponse.json(page2);
      }),
    );

    renderRoute(`/executions/${EXEC_ID}/logs`);

    expect(await screen.findByText('Claimed execution attempt 1')).toBeInTheDocument();
    expect(afterIds).toEqual([0]);

    // Expand metadata
    await user.click(screen.getByRole('button', { name: /metadata/i }));
    expect(screen.getByText(/"source": "orders-db"/)).toBeInTheDocument();

    // Load More -> uses nextCursor=10 and does NOT refetch afterId=0
    await user.click(screen.getByRole('button', { name: /load more/i }));
    expect(await screen.findByText('Completed with warnings')).toBeInTheDocument();
    expect(afterIds).toEqual([0, 10]);

    // Update handler so cursor=null stops further pagination
    server.use(
      http.get(`/api/v1/executions/${EXEC_ID}/logs`, ({ request }) => {
        const afterId = Number(new URL(request.url).searchParams.get('afterId') ?? '0');
        afterIds.push(afterId);
        return HttpResponse.json({
          executionId: EXEC_ID,
          logs: [],
          nextCursor: null,
        } satisfies JobLogsPage);
      }),
    );

    await user.click(screen.getByRole('button', { name: /load more/i }));
    expect(await screen.findByText('End of available logs')).toBeInTheDocument();
    expect(screen.queryByRole('button', { name: /load more/i })).not.toBeInTheDocument();
  });

  it('6. handles loading, empty logs, and API error states', async () => {
    const deferred = createDeferred<Response>();
    server.use(http.get(`/api/v1/executions/${EXEC_ID}/logs`, () => deferred.promise));

    renderRoute(`/executions/${EXEC_ID}/logs`);
    expect(await screen.findByText('Loading execution logs...')).toBeInTheDocument();

    deferred.resolve(
      HttpResponse.json({
        executionId: EXEC_ID,
        logs: [],
        nextCursor: 0,
      } satisfies JobLogsPage),
    );
    expect(await screen.findByText('No logs recorded')).toBeInTheDocument();

    server.use(
      http.get(`/api/v1/executions/${EXEC_ID}/logs`, () =>
        HttpResponse.json(
          { status: 403, title: 'Forbidden', detail: 'Access denied' },
          { status: 403 },
        ),
      ),
    );

    const user = userEvent.setup();
    await user.click(screen.getByRole('button', { name: /refresh/i }));
    expect(await screen.findByText('Access denied')).toBeInTheDocument();
  });
});

