import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { render, screen } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { http, HttpResponse } from 'msw';
import { MemoryRouter } from 'react-router-dom';
import { describe, expect, it, vi } from 'vitest';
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
import { ADMIN_PROFILE, DEMO_PROFILE, server, USER_PROFILE } from './mswHandlers';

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

  it('supports editing JsonPayloadEditor, template switching, Reset template, validation, and submission on /app/playground', async () => {
    const user = userEvent.setup();
    const postSpy = vi.fn();
    let capturedBody: CreateJobRequest | null = null;

    server.use(
      http.get('/api/v1/jobs', () =>
        HttpResponse.json({
          content: [],
          number: 0,
          size: 20,
          totalElements: 0,
          totalPages: 0,
          first: true,
          last: true,
          empty: true,
        }),
      ),
      http.get('/api/v1/jobs/job-play-2/executions', () =>
        HttpResponse.json({
          executions: [],
          page: 0,
          size: 10,
          totalElements: 0,
          totalPages: 0,
          hasNext: false,
        }),
      ),
      http.post('/api/v1/jobs', async ({ request }) => {
        postSpy();
        capturedBody = (await request.json()) as CreateJobRequest;
        return HttpResponse.json(
          {
            id: 'job-play-2',
            scheduleId: null,
            name: capturedBody.name,
            jobType: capturedBody.jobType,
            priority: capturedBody.priority ?? 'HIGH',
            status: 'QUEUED',
            scheduleType: 'IMMEDIATE',
            scheduledAt: null,
            nextRunAt: null,
            maxRetries: 3,
            retryCount: 0,
            timeoutMs: 300000,
            idempotencyKey: 'idem-2',
            payload: capturedBody.payload ?? {},
            createdAt: '2026-12-15T10:00:00Z',
            updatedAt: '2026-12-15T10:00:00Z',
          },
          { status: 201 },
        );
      }),
    );

    renderAuthenticated(USER_PROFILE, ['/app/playground']);

    // Default DATA_SYNC playground template values
    expect(await screen.findByLabelText('Value for recordCount')).toHaveValue('100');
    expect(screen.getByLabelText('Value for batchSize')).toHaveValue('50');

    // Switch to REPORT_GENERATION while clean -> loads report template with PDF default and structured sections
    await user.selectOptions(screen.getByLabelText(/job type/i), 'REPORT_GENERATION');
    expect(screen.getByLabelText('Value for reportType')).toHaveValue('daily-reconciliation');
    expect(screen.getByLabelText(/report title/i)).toHaveValue('Daily Reconciliation Report');
    expect(screen.getByLabelText('Section 1 Name')).toHaveValue('Executive Summary');
    const formatSelect = screen.getByLabelText(/report format/i) as HTMLSelectElement;
    expect(Array.from(formatSelect.options).map((o) => o.value)).toEqual(['PDF', 'JSON', 'CSV']);
    expect(formatSelect).toHaveValue('PDF');

    // Edit format & test Reset template
    await user.selectOptions(formatSelect, 'CSV');
    expect(screen.getByLabelText('Value for format')).toHaveValue('CSV');
    await user.click(screen.getByRole('button', { name: /reset template/i }));
    expect(screen.getByLabelText('Value for format')).toHaveValue('PDF');
    expect(screen.getByLabelText(/report format/i)).toHaveValue('PDF');

    // Empty key parameter blocks POST /api/v1/jobs
    await user.click(screen.getByRole('button', { name: /add parameter/i }));
    await user.click(screen.getByRole('button', { name: /submit job/i }));
    expect(await screen.findByText('Key cannot be empty')).toBeInTheDocument();
    expect(postSpy).not.toHaveBeenCalled();

    // Duplicate key blocks POST /api/v1/jobs
    const allKeyInputs = screen.getAllByLabelText(/^Key for row /);
    const addedKeyInput = allKeyInputs[allKeyInputs.length - 1]!;
    await user.type(addedKeyInput, 'format');
    await user.click(screen.getByRole('button', { name: /submit job/i }));
    expect(await screen.findAllByText('Duplicate key "format"')).toHaveLength(2);
    expect(postSpy).not.toHaveBeenCalled();

    // Fix key to unique null field, clear required report title -> blocks POST /api/v1/jobs
    await user.clear(addedKeyInput);
    await user.type(addedKeyInput, 'optionalNote');
    await user.selectOptions(screen.getByLabelText('Type for optionalNote'), 'null');

    const titleInput = screen.getByLabelText(/report title/i);
    await user.clear(titleInput);
    await user.type(screen.getByLabelText('Section 1 Name'), ' ');
    await user.clear(screen.getByLabelText('Section 1 Name'));
    await user.click(screen.getByRole('button', { name: /submit job/i }));
    expect(
      await screen.findByText('Payload field "sections[0].name" must be a non-blank string'),
    ).toBeInTheDocument();
    expect(postSpy).not.toHaveBeenCalled();

    // Fix section name, configure title, select CSV via Report Format, and submit -> sends exact selected format
    const sec1Name = screen.getByLabelText('Section 1 Name');
    await user.click(sec1Name);
    await user.paste('Executive Summary');
    await user.click(titleInput);
    await user.paste('Playground Ops Report');
    await user.selectOptions(screen.getByLabelText(/report format/i), 'CSV');
    expect(screen.getByLabelText('Value for format')).toHaveValue('CSV');
    await user.click(screen.getByRole('button', { name: /submit job/i }));
    expect(await screen.findByText('Job submitted to backend')).toBeInTheDocument();
    expect(postSpy).toHaveBeenCalledTimes(1);

    expect(capturedBody).toMatchObject({
      name: 'playground-sync-job',
      jobType: 'REPORT_GENERATION',
      payload: {
        reportType: 'daily-reconciliation',
        format: 'CSV',
        title: 'Playground Ops Report',
        optionalNote: null,
      },
    });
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

  it('redirects USER away from /admin/workers to /forbidden and allows ADMIN after login', async () => {
    const user = userEvent.setup();
    renderAuthenticated(USER_PROFILE, ['/admin/workers']);
    expect(await screen.findByText('403 FORBIDDEN')).toBeInTheDocument();

    // Sign out and log back in as ADMIN
    server.use(
      http.post('/api/v1/auth/logout', () => new HttpResponse(null, { status: 204 })),
      http.post('/api/v1/auth/login', () =>
        HttpResponse.json({
          accessToken: 'access-admin-new',
          refreshToken: 'refresh-admin-new',
          tokenType: 'Bearer',
          expiresInSeconds: 900,
          user: ADMIN_PROFILE,
        }),
      ),
      http.get('/api/v1/workers', () =>
        HttpResponse.json({
          workers: [],
          page: 0,
          size: 20,
          totalElements: 0,
          totalPages: 0,
          hasNext: false,
        }),
      ),
    );

    await user.click(screen.getByRole('link', { name: /return to dashboard/i }));
    await user.click(await screen.findByRole('button', { name: /sign out/i }));

    await user.type(await screen.findByLabelText(/email/i), ADMIN_PROFILE.email);
    await user.type(screen.getByLabelText(/password/i), 'secret1234');
    await user.click(screen.getByRole('button', { name: /sign in/i }));

    await user.click(await screen.findByRole('link', { name: 'Workers' }));
    expect(await screen.findByRole('heading', { name: 'Workers' })).toBeInTheDocument();
    expect(screen.queryByText('403 FORBIDDEN')).not.toBeInTheDocument();
  });

  it('renders DEMO badge, hides HTTP_WEBHOOK, and enforces demo defaults for DEMO accounts', async () => {
    const user = userEvent.setup();
    server.use(
      http.get('/api/v1/jobs', () =>
        HttpResponse.json({
          content: [],
          number: 0,
          size: 20,
          totalElements: 0,
          totalPages: 0,
          first: true,
          last: true,
          empty: true,
        }),
      ),
    );

    renderAuthenticated(DEMO_PROFILE, ['/jobs']);

    expect(await screen.findByTestId('topbar-role-badge')).toHaveTextContent('DEMO');

    await user.click(await screen.findByRole('button', { name: /create job/i }));
    const dialog = await screen.findByRole('dialog');
    expect(dialog).toHaveTextContent(/demo mode active/i);

    const jobTypeSelect = dialog.querySelector('select') as HTMLSelectElement;
    expect(jobTypeSelect).toBeTruthy();
    const options = Array.from(jobTypeSelect.options).map((o) => o.value);
    expect(options).toContain('DATA_SYNC');
    expect(options).toContain('REPORT_GENERATION');
    expect(options).not.toContain('HTTP_WEBHOOK');

    expect((dialog.querySelector('input[name="maxRetries"]') as HTMLInputElement).value).toBe('2');
    expect((dialog.querySelector('input[name="timeoutMs"]') as HTMLInputElement).value).toBe('60000');
  });
});
