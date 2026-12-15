import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { render, screen } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { http, HttpResponse } from 'msw';
import { MemoryRouter } from 'react-router-dom';
import { describe, expect, it } from 'vitest';
import { AppRoutes } from '../App';
import { REFRESH_TOKEN_STORAGE_KEY } from '../api/client';
import type {
  CreateJobRequest,
  DlqEntryResponse,
  JobResponse,
  OutboxEventResponse,
  UserProfileResponse,
  WorkerResponse,
} from '../api/types';
import { AuthProvider } from '../auth/AuthContext';
import { ToastProvider } from '../components/ui';
import { ADMIN_PROFILE, server, USER_PROFILE } from './mswHandlers';

function renderAuthenticated(profile: UserProfileResponse, initialEntries: string[]) {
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
    defaultOptions: { queries: { retry: false, refetchOnWindowFocus: false } },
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

describe('Authenticated Playground (/app/playground) and Admin Pages', () => {
  it('submits real DATA_SYNC job on /app/playground, inspects execution workerId and logs, and restricts worker fleet for USER', async () => {
    const user = userEvent.setup();
    let capturedBody: CreateJobRequest | null = null;
    const createdJob: JobResponse = {
      id: 'job-play-1',
      scheduleId: null,
      name: 'playground-sync-job',
      jobType: 'DATA_SYNC',
      priority: 'HIGH',
      status: 'COMPLETED',
      scheduleType: 'IMMEDIATE',
      scheduledAt: null,
      nextRunAt: null,
      maxRetries: 3,
      retryCount: 0,
      timeoutMs: 300000,
      idempotencyKey: 'idem-1',
      payload: { source: 'orders-db' },
      createdAt: '2026-12-15T10:00:00Z',
      updatedAt: '2026-12-15T10:00:05Z',
    };
    let jobsList: JobResponse[] = [];

    server.use(
      http.get('/api/v1/jobs', () =>
        HttpResponse.json({
          content: jobsList,
          number: 0,
          size: 20,
          totalElements: jobsList.length,
          totalPages: jobsList.length === 0 ? 0 : 1,
          first: true,
          last: true,
          empty: jobsList.length === 0,
        }),
      ),
      http.post('/api/v1/jobs', async ({ request }) => {
        capturedBody = (await request.json()) as CreateJobRequest;
        jobsList = [createdJob];
        return HttpResponse.json(createdJob, { status: 201 });
      }),
      http.get('/api/v1/jobs/job-play-1/executions', () =>
        HttpResponse.json({
          executions: [
            {
              id: 'exec-1',
              jobId: 'job-play-1',
              workerId: 'worker-prod-01',
              attemptNumber: 1,
              status: 'COMPLETED',
              startedAt: '2026-12-15T10:00:01Z',
              finishedAt: '2026-12-15T10:00:05Z',
              durationMs: 420,
              errorMessage: null,
              resultSummary: null,
            },
          ],
          page: 0,
          size: 10,
          totalElements: 1,
          totalPages: 1,
          hasNext: false,
        }),
      ),
      http.get('/api/v1/executions/exec-1/logs', () =>
        HttpResponse.json({
          executionId: 'exec-1',
          logs: [
            {
              id: 1,
              level: 'INFO',
              message: 'Synced 100 rows cleanly',
              metadata: null,
              loggedAt: '2026-12-15T10:00:04Z',
            },
          ],
          nextCursor: null,
        }),
      ),
    );

    renderAuthenticated(USER_PROFILE, ['/app/playground']);

    expect(
      await screen.findByText(/cluster-wide worker fleet listing requires admin role/i),
    ).toBeInTheDocument();

    await user.click(screen.getByRole('button', { name: /submit job/i }));
    expect(await screen.findByText('Job submitted to backend')).toBeInTheDocument();
    expect(capturedBody).toMatchObject({
      name: 'playground-sync-job',
      jobType: 'DATA_SYNC',
      priority: 'HIGH',
      scheduleType: 'IMMEDIATE',
    });

    expect(await screen.findByText(/worker-prod-01/i)).toBeInTheDocument();
    expect(screen.getByText('420 ms')).toBeInTheDocument();
    expect(screen.getByText(/Synced 100 rows cleanly/i)).toBeInTheDocument();
  });

  it('renders real Workers, DLQ replay, and Outbox retry for ADMIN', async () => {
    const user = userEvent.setup();
    const worker: WorkerResponse = {
      id: 'worker-01',
      hostname: 'ip-10-0-1-12',
      status: 'ACTIVE',
      version: '1.0.0',
      registeredAt: '2026-12-15T08:00:00Z',
      lastHeartbeatAt: '2026-12-15T10:00:00Z',
      maxConcurrency: 50,
      activeJobs: 3,
      availableCapacity: 47,
      heartbeatAgeSeconds: 2,
      heartbeatHealthy: true,
    };

    const dlqEntry: DlqEntryResponse = {
      id: 'dlq-1',
      jobId: 'job-failed-1',
      lastExecutionId: 'exec-fail-1',
      jobSnapshot: {},
      failureReason: 'Connection refused',
      totalAttempts: 3,
      failedAt: '2026-12-15T09:00:00Z',
      reprocessedAt: null,
      reprocessedBy: null,
    };

    const outboxEvent: OutboxEventResponse = {
      id: 'outbox-1',
      aggregateType: 'JOB',
      aggregateId: 'aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee',
      eventType: 'JOB_CREATED',
      payload: {},
      status: 'FAILED',
      retryCount: 2,
      maxRetries: 5,
      nextAttemptAt: '2026-12-15T09:05:00Z',
      lastError: 'Redis timeout',
      lockedBy: null,
      lockedUntil: null,
      createdAt: '2026-12-15T09:00:00Z',
      publishedAt: null,
    };

    server.use(
      http.get('/api/v1/workers', () =>
        HttpResponse.json({
          workers: [worker],
          page: 0,
          size: 20,
          totalElements: 1,
          totalPages: 1,
          hasNext: false,
        }),
      ),
      http.get('/api/v1/dlq', () =>
        HttpResponse.json({
          entries: [dlqEntry],
          page: 0,
          size: 20,
          totalElements: 1,
          totalPages: 1,
          hasNext: false,
        }),
      ),
      http.post('/api/v1/dlq/dlq-1/replay', () =>
        HttpResponse.json({
          dlqId: 'dlq-1',
          jobId: 'job-failed-1',
          status: 'QUEUED',
          reprocessedAt: '2026-12-15T10:01:00Z',
          reprocessedBy: ADMIN_PROFILE.id,
        }),
      ),
      http.get('/api/v1/admin/outbox', () =>
        HttpResponse.json({
          events: [outboxEvent],
          page: 0,
          size: 20,
          totalElements: 1,
          totalPages: 1,
          hasNext: false,
        }),
      ),
      http.post('/api/v1/admin/outbox/outbox-1/retry', () =>
        HttpResponse.json({
          id: 'outbox-1',
          status: 'PENDING',
          retryCount: 2,
          nextAttemptAt: '2026-12-15T10:02:00Z',
        }),
      ),
    );

    renderAuthenticated(ADMIN_PROFILE, ['/admin/workers']);
    expect(await screen.findByText('worker-01')).toBeInTheDocument();
    expect(screen.getByText('3 / 50')).toBeInTheDocument();

    await user.click(screen.getByRole('link', { name: 'Dead Letter Queue' }));
    expect(await screen.findByText('Connection refused')).toBeInTheDocument();
    await user.click(screen.getByRole('button', { name: /replay/i }));
    expect(await screen.findByText('DLQ entry replayed')).toBeInTheDocument();

    await user.click(screen.getByRole('link', { name: 'Outbox' }));
    expect(await screen.findByText('JOB_CREATED')).toBeInTheDocument();
    await user.click(screen.getByRole('button', { name: /retry/i }));
    expect(await screen.findByText('Outbox event queued for retry')).toBeInTheDocument();
  });
});
