import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { render, screen, waitFor, within } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { http, HttpResponse } from 'msw';
import { MemoryRouter } from 'react-router-dom';
import { describe, expect, it, vi } from 'vitest';
import { AppRoutes } from '../App';
import { REFRESH_TOKEN_STORAGE_KEY } from '../api/client';
import type { CreateScheduleRequest, ScheduleResponse, SpringPage } from '../api/types';
import { AuthProvider } from '../auth/AuthContext';
import { ToastProvider } from '../components/ui';
import { createDeferred, server, USER_PROFILE } from './mswHandlers';

function makeSchedule(overrides: Partial<ScheduleResponse> = {}): ScheduleResponse {
  return {
    id: 'bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb',
    name: 'hourly-orders-sync',
    jobType: 'DATA_SYNC',
    priority: 'HIGH',
    cronExpression: '0 0 * * * *',
    timezone: 'UTC',
    misfirePolicy: 'FIRE_ONCE',
    maxRetries: 3,
    timeoutMs: 300000,
    isActive: true,
    lastRunAt: '2026-12-15T09:00:00Z',
    nextRunAt: '2026-12-15T10:00:00Z',
    payload: { source: 'orders-db', destination: 'analytics-warehouse' },
    createdAt: '2026-12-10T10:00:00Z',
    updatedAt: '2026-12-15T09:00:00Z',
    ...overrides,
  };
}

function makeSpringPage(
  content: ScheduleResponse[],
  number = 0,
  totalElements = content.length,
  totalPages = content.length === 0 ? 0 : 1,
  last = true,
): SpringPage<ScheduleResponse> {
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

function renderSchedulesPage() {
  window.sessionStorage.setItem(REFRESH_TOKEN_STORAGE_KEY, 'refresh-schedules');
  server.use(
    http.post('/api/v1/auth/refresh', () =>
      HttpResponse.json({
        accessToken: 'access-schedules',
        refreshToken: 'refresh-schedules-2',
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

  const result = render(
    <QueryClientProvider client={queryClient}>
      <MemoryRouter initialEntries={['/schedules']}>
        <ToastProvider>
          <AuthProvider>
            <AppRoutes />
          </AuthProvider>
        </ToastProvider>
      </MemoryRouter>
    </QueryClientProvider>,
  );

  return { ...result, queryClient };
}

describe('Schedules Page (/schedules)', () => {
  it('shows loading state, renders all schedule columns, and supports manual refresh', async () => {
    const user = userEvent.setup();
    const deferred = createDeferred<Response>();
    let fetchCount = 0;

    server.use(
      http.get('/api/v1/schedules', () => {
        fetchCount += 1;
        if (fetchCount === 1) {
          return deferred.promise;
        }
        return HttpResponse.json(
          makeSpringPage([makeSchedule({ name: 'refreshed-schedule', isActive: false })]),
        );
      }),
    );

    renderSchedulesPage();
    expect(await screen.findByText('Loading schedules...')).toBeInTheDocument();

    deferred.resolve(HttpResponse.json(makeSpringPage([makeSchedule()])));

    expect(await screen.findByText('hourly-orders-sync')).toBeInTheDocument();
    const table = within(screen.getByRole('table'));
    expect(table.getByText('DATA_SYNC')).toBeInTheDocument();
    expect(table.getByText('HIGH')).toBeInTheDocument();
    expect(table.getByText('0 0 * * * *')).toBeInTheDocument();
    expect(table.getByText('UTC')).toBeInTheDocument();
    expect(table.getByText('ACTIVE')).toBeInTheDocument();
    expect(table.getByRole('button', { name: /pause/i })).toBeInTheDocument();
    expect(table.getByRole('button', { name: /delete/i })).toBeInTheDocument();

    await user.click(screen.getByRole('button', { name: /refresh/i }));
    expect(await screen.findByText('refreshed-schedule')).toBeInTheDocument();
    expect(within(screen.getByRole('table')).getByText('PAUSED')).toBeInTheDocument();
    expect(fetchCount).toBe(2);
  });

  it('renders empty state and error state with retry', async () => {
    const user = userEvent.setup();
    let shouldFail = true;

    server.use(
      http.get('/api/v1/schedules', () => {
        if (shouldFail) {
          return HttpResponse.json(
            {
              type: 'https://runweave.io/errors/internal-error',
              title: 'Internal Server Error',
              status: 500,
              detail: 'Schedules query failed',
            },
            { status: 500 },
          );
        }
        return HttpResponse.json(makeSpringPage([]));
      }),
    );

    renderSchedulesPage();
    expect(await screen.findByText('Schedules query failed')).toBeInTheDocument();

    shouldFail = false;
    await user.click(screen.getByRole('button', { name: /retry/i }));
    expect(await screen.findByText('No schedules yet')).toBeInTheDocument();
  });

  it('supports Spring pagination across pages', async () => {
    const user = userEvent.setup();
    const requests: string[] = [];

    server.use(
      http.get('/api/v1/schedules', ({ request }) => {
        const url = new URL(request.url);
        requests.push(url.search);
        const page = Number(url.searchParams.get('page') ?? '0');
        if (page === 1) {
          return HttpResponse.json(
            makeSpringPage([makeSchedule({ id: 'sched-p1', name: 'page-1-schedule' })], 1, 21, 2, true),
          );
        }
        return HttpResponse.json(
          makeSpringPage([makeSchedule({ id: 'sched-p0', name: 'page-0-schedule' })], 0, 21, 2, false),
        );
      }),
    );

    renderSchedulesPage();
    expect(await screen.findByText('page-0-schedule')).toBeInTheDocument();

    await user.click(screen.getByRole('button', { name: /next page/i }));
    expect(await screen.findByText('page-1-schedule')).toBeInTheDocument();
    expect(requests.at(-1)).toContain('page=1');

    await user.click(screen.getByRole('button', { name: /previous page/i }));
    expect(await screen.findByText('page-0-schedule')).toBeInTheDocument();
    expect(requests.at(-1)).toContain('page=0');
  });

  it('validates CreateScheduleModal fields and restricts job types and misfire policies', async () => {
    const user = userEvent.setup();
    renderSchedulesPage();

    await user.click(await screen.findByRole('button', { name: /create schedule/i }));

    // Only DATA_SYNC and REPORT_GENERATION are supported
    const jobTypeSelect = screen.getByLabelText(/job type/i) as HTMLSelectElement;
    const jobTypeOptions = Array.from(jobTypeSelect.options).map((o) => o.value);
    expect(jobTypeOptions).toEqual(['DATA_SYNC', 'REPORT_GENERATION']);

    // Misfire policy supports SKIP, FIRE_ONCE, and CATCH_UP
    const misfireSelect = screen.getByLabelText(/misfire policy/i) as HTMLSelectElement;
    const misfireOptions = Array.from(misfireSelect.options).map((o) => o.value);
    expect(misfireOptions).toEqual(['FIRE_ONCE', 'SKIP', 'CATCH_UP']);

    // Missing name
    await user.click(screen.getByRole('button', { name: /submit schedule/i }));
    expect(await screen.findByText('Schedule name is required')).toBeInTheDocument();

    // Name > 200 chars
    const nameInput = screen.getByLabelText(/schedule name/i) as HTMLInputElement;
    nameInput.removeAttribute('maxLength');
    await user.click(nameInput);
    await user.paste('a'.repeat(201));
    await user.click(screen.getByRole('button', { name: /submit schedule/i }));
    expect(await screen.findByText('Schedule name must not exceed 200 characters')).toBeInTheDocument();

    await user.clear(nameInput);
    await user.type(nameInput, 'valid-schedule');

    // Invalid 5-field cron (must be 6-field Spring cron)
    const cronInput = screen.getByLabelText(/cron expression/i);
    await user.clear(cronInput);
    await user.type(cronInput, '*/5 * * * *');
    await user.click(screen.getByRole('button', { name: /submit schedule/i }));
    expect(
      await screen.findByText(
        'Cron expression must be a 6-field Spring cron (sec min hour day month weekday)',
      ),
    ).toBeInTheDocument();

    await user.clear(cronInput);
    await user.type(cronInput, '0 */5 * * * *');

    // Invalid timezone
    const tzInput = screen.getByLabelText(/timezone/i);
    await user.clear(tzInput);
    await user.type(tzInput, 'Mars/Olympus_Mons');
    await user.click(screen.getByRole('button', { name: /submit schedule/i }));
    expect(
      await screen.findByText('Enter a valid IANA timezone (e.g. UTC, America/New_York)'),
    ).toBeInTheDocument();

    await user.clear(tzInput);
    await user.type(tzInput, 'America/New_York');

    // Rejects unsupported XLSX format for REPORT_GENERATION schedule
    await user.selectOptions(jobTypeSelect, 'REPORT_GENERATION');
    const payloadInput = screen.getByLabelText(/payload/i);
    await user.clear(payloadInput);
    await user.click(payloadInput);
    await user.paste('{"reportType":"daily","format":"XLSX","sections":3}');
    await user.click(screen.getByRole('button', { name: /submit schedule/i }));
    expect(
      await screen.findByText('Unsupported report format "XLSX". Supported formats are PDF, JSON, and CSV.'),
    ).toBeInTheDocument();

    // Invalid JSON payload
    await user.clear(payloadInput);
    await user.click(payloadInput);
    await user.paste('{bad-json');
    await user.click(screen.getByRole('button', { name: /submit schedule/i }));
    expect(await screen.findByText('Payload must be valid JSON')).toBeInTheDocument();
  });

  it('submits valid schedule, maps backend validation errors, and invalidates queries', async () => {
    const user = userEvent.setup();
    let capturedBody: CreateScheduleRequest | null = null;
    let attempt = 0;

    server.use(
      http.post('/api/v1/schedules', async ({ request }) => {
        attempt += 1;
        capturedBody = (await request.json()) as CreateScheduleRequest;
        if (attempt === 1) {
          return HttpResponse.json(
            {
              type: 'https://runweave.io/errors/validation-failed',
              title: 'Validation Failed',
              status: 400,
              detail: 'Request validation failed',
              errors: { cronExpression: 'Invalid 6-field Spring cron expression' },
            },
            { status: 400 },
          );
        }
        return HttpResponse.json(
          makeSchedule({
            id: 'new-sched-id',
            name: capturedBody.name,
            jobType: capturedBody.jobType,
            cronExpression: capturedBody.cronExpression,
            timezone: capturedBody.timezone ?? 'UTC',
            misfirePolicy: capturedBody.misfirePolicy ?? 'FIRE_ONCE',
          }),
          { status: 201 },
        );
      }),
    );

    const { queryClient } = renderSchedulesPage();
    const invalidateSpy = vi.spyOn(queryClient, 'invalidateQueries');

    await user.click(await screen.findByRole('button', { name: /create schedule/i }));
    await user.type(screen.getByLabelText(/schedule name/i), 'nightly-report');
    await user.selectOptions(screen.getByLabelText(/job type/i), 'REPORT_GENERATION');

    const formatSelect = screen.getByLabelText(/report format/i) as HTMLSelectElement;
    expect(Array.from(formatSelect.options).map((o) => o.value)).toEqual(['PDF', 'JSON', 'CSV']);
    expect(formatSelect).toHaveValue('PDF');
    await user.selectOptions(formatSelect, 'CSV');

    await user.selectOptions(screen.getByLabelText(/misfire policy/i), 'CATCH_UP');

    // First attempt -> backend 400 maps field error
    await user.click(screen.getByRole('button', { name: /submit schedule/i }));
    expect(await screen.findByText('Invalid 6-field Spring cron expression')).toBeInTheDocument();

    // Second attempt -> succeeds with CSV payload unchanged
    await user.click(screen.getByRole('button', { name: /submit schedule/i }));
    expect(await screen.findByText('Schedule created')).toBeInTheDocument();
    expect(capturedBody).toMatchObject({
      name: 'nightly-report',
      jobType: 'REPORT_GENERATION',
      misfirePolicy: 'CATCH_UP',
      cronExpression: '0 */5 * * * *',
      timezone: 'UTC',
      payload: {
        reportType: 'daily-reconciliation',
        format: 'CSV',
        title: 'Daily Reconciliation Report',
      },
    });
    expect(invalidateSpy).toHaveBeenCalled();
  });

  it('pauses an active schedule and resumes a paused schedule', async () => {
    const user = userEvent.setup();
    let isActive = true;
    const calledActions: string[] = [];

    server.use(
      http.get('/api/v1/schedules', () =>
        HttpResponse.json(makeSpringPage([makeSchedule({ isActive })])),
      ),
      http.post('/api/v1/schedules/:scheduleId/pause', () => {
        calledActions.push('pause');
        isActive = false;
        return HttpResponse.json(makeSchedule({ isActive: false }));
      }),
      http.post('/api/v1/schedules/:scheduleId/resume', () => {
        calledActions.push('resume');
        isActive = true;
        return HttpResponse.json(makeSchedule({ isActive: true }));
      }),
    );

    renderSchedulesPage();
    expect(await screen.findByText('ACTIVE')).toBeInTheDocument();

    await user.click(screen.getByRole('button', { name: /pause/i }));
    expect(await screen.findByText('Schedule paused')).toBeInTheDocument();
    expect(await screen.findByText('PAUSED')).toBeInTheDocument();
    expect(calledActions).toEqual(['pause']);

    await user.click(screen.getByRole('button', { name: /resume/i }));
    expect(await screen.findByText('Schedule resumed')).toBeInTheDocument();
    expect(await screen.findByText('ACTIVE')).toBeInTheDocument();
    expect(calledActions).toEqual(['pause', 'resume']);
  });

  it('requires confirmation before deleting a schedule and removes it on confirm', async () => {
    const user = userEvent.setup();
    let deleted = false;
    let deleteCount = 0;

    server.use(
      http.get('/api/v1/schedules', () =>
        HttpResponse.json(makeSpringPage(deleted ? [] : [makeSchedule()])),
      ),
      http.delete('/api/v1/schedules/:scheduleId', () => {
        deleteCount += 1;
        deleted = true;
        return new HttpResponse(null, { status: 204 });
      }),
    );

    renderSchedulesPage();
    expect(await screen.findByText('hourly-orders-sync')).toBeInTheDocument();

    // Open delete modal and cancel first
    await user.click(screen.getByRole('button', { name: /delete/i }));
    expect(await screen.findByRole('dialog', { name: 'Delete Schedule' })).toBeInTheDocument();
    await user.click(screen.getByRole('button', { name: /keep schedule/i }));
    await waitFor(() =>
      expect(screen.queryByRole('dialog', { name: 'Delete Schedule' })).not.toBeInTheDocument(),
    );
    expect(deleteCount).toBe(0);

    // Re-open and confirm delete
    await user.click(screen.getByRole('button', { name: /delete/i }));
    await user.click(screen.getByRole('button', { name: /confirm delete/i }));
    expect(await screen.findByText('Schedule deleted')).toBeInTheDocument();
    expect(await screen.findByText('No schedules yet')).toBeInTheDocument();
    expect(deleteCount).toBe(1);
  });

  it('clears stale payload validation errors when invalid JSON is fixed or Reset template is clicked', async () => {
    const user = userEvent.setup();
    renderSchedulesPage();

    await user.click(await screen.findByRole('button', { name: /create schedule/i }));
    const dialog = screen.getByRole('dialog', { name: /create schedule/i });
    await user.type(within(dialog).getByLabelText(/schedule name/i), 'schedule-recovery-test');
    await user.selectOptions(within(dialog).getByLabelText(/job type/i), 'REPORT_GENERATION');

    const payloadInput = within(dialog).getByLabelText(/payload \(json object\)/i) as HTMLTextAreaElement;

    // 1. Enter broken JSON and submit -> shows JSON error and hides report title input
    await user.clear(payloadInput);
    await user.click(payloadInput);
    await user.paste('{broken-json');
    expect(within(dialog).queryByLabelText(/report title/i)).not.toBeInTheDocument();

    await user.click(within(dialog).getByRole('button', { name: /submit schedule/i }));
    expect(await within(dialog).findByText('Payload must be valid JSON')).toBeInTheDocument();

    // 2. Fix JSON back to a valid report payload -> clears stale error AND restores report builder
    await user.clear(payloadInput);
    await user.click(payloadInput);
    await user.paste(
      JSON.stringify({
        reportType: 'daily-reconciliation',
        format: 'PDF',
        title: 'Recovered Report',
        sections: [{ name: 'Summary', type: 'TEXT', content: 'Recovered content' }],
      }),
    );

    expect(within(dialog).queryByText('Payload must be valid JSON')).not.toBeInTheDocument();
    expect(within(dialog).getByLabelText(/report title/i)).toHaveValue('Recovered Report');

    // 3. Enter invalid report payload, submit, then click Reset template -> clears stale payload error
    await user.clear(payloadInput);
    await user.click(payloadInput);
    await user.paste('{"reportType":"daily","format":"XLSX"}');
    await user.click(within(dialog).getByRole('button', { name: /submit schedule/i }));
    expect(
      await within(dialog).findByText(
        'Unsupported report format "XLSX". Supported formats are PDF, JSON, and CSV.',
      ),
    ).toBeInTheDocument();

    await user.click(within(dialog).getByRole('button', { name: /reset template/i }));
    expect(
      within(dialog).queryByText(
        'Unsupported report format "XLSX". Supported formats are PDF, JSON, and CSV.',
      ),
    ).not.toBeInTheDocument();
    expect(within(dialog).getByLabelText(/report title/i)).toHaveValue('Daily Reconciliation Report');
  });
});
