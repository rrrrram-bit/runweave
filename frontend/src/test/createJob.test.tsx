import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { render, screen, waitFor, within } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { http, HttpResponse } from 'msw';
import { MemoryRouter } from 'react-router-dom';
import { describe, expect, it, vi } from 'vitest';
import { AppRoutes } from '../App';
import { REFRESH_TOKEN_STORAGE_KEY } from '../api/client';
import type { CreateJobRequest, JobResponse, SpringPage } from '../api/types';
import { AuthProvider } from '../auth/AuthContext';
import { ToastProvider } from '../components/ui';
import { server, USER_PROFILE, USER_SUMMARY } from './mswHandlers';

const EMPTY_JOBS_PAGE: SpringPage<JobResponse> = {
  content: [],
  number: 0,
  size: 20,
  totalElements: 0,
  totalPages: 0,
  first: true,
  last: true,
  empty: true,
};

function renderJobsWithCreate() {
  window.sessionStorage.setItem(REFRESH_TOKEN_STORAGE_KEY, 'refresh-create');
  server.use(
    http.post('/api/v1/auth/refresh', () =>
      HttpResponse.json({
        accessToken: 'access-create',
        refreshToken: 'refresh-create-2',
        tokenType: 'Bearer',
        expiresInSeconds: 900,
        user: USER_PROFILE,
      }),
    ),
    http.get('/api/v1/auth/me', () => HttpResponse.json(USER_PROFILE)),
    http.get('/api/v1/jobs', () => HttpResponse.json(EMPTY_JOBS_PAGE)),
    http.get('/api/v1/dashboard/summary', () => HttpResponse.json(USER_SUMMARY)),
  );

  const queryClient = new QueryClient({
    defaultOptions: { queries: { retry: false, refetchOnWindowFocus: false } },
  });

  const result = render(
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

  return { ...result, queryClient };
}

describe('Create Job Modal', () => {
  it('1, 2, 3, 4 & 5. validates name, >200 char name, empty/duplicate payload keys, invalid number, blocks POST, and submits once fixed', async () => {
    const user = userEvent.setup();
    const postSpy = vi.fn();
    let capturedBody: CreateJobRequest | null = null;

    server.use(
      http.post('/api/v1/jobs', async ({ request }) => {
        postSpy();
        capturedBody = (await request.json()) as CreateJobRequest;
        return HttpResponse.json(
          {
            id: 'fixed-job-id',
            scheduleId: null,
            name: capturedBody.name,
            jobType: capturedBody.jobType,
            priority: capturedBody.priority ?? 'NORMAL',
            status: 'QUEUED',
            scheduleType: 'IMMEDIATE',
            scheduledAt: null,
            nextRunAt: null,
            maxRetries: 3,
            retryCount: 0,
            timeoutMs: 300000,
            idempotencyKey: null,
            payload: capturedBody.payload ?? {},
            createdAt: '2026-12-10T10:00:00Z',
            updatedAt: '2026-12-10T10:00:00Z',
          },
          { status: 201 },
        );
      }),
    );

    renderJobsWithCreate();

    await user.click(await screen.findByRole('button', { name: /create job/i }));

    // 1. Missing name
    await user.click(screen.getByRole('button', { name: /submit job/i }));
    expect(await screen.findByText('Job name is required')).toBeInTheDocument();
    expect(postSpy).not.toHaveBeenCalled();

    // 2. Name > 200 chars (bypass maxLength attribute by typing or pasting; test via value > 200)
    const nameInput = screen.getByLabelText(/job name/i) as HTMLInputElement;
    nameInput.removeAttribute('maxLength');
    await user.clear(nameInput);
    await user.click(nameInput);
    await user.paste('a'.repeat(201));
    await user.click(screen.getByRole('button', { name: /submit job/i }));
    expect(await screen.findByText('Job name must not exceed 200 characters')).toBeInTheDocument();
    expect(postSpy).not.toHaveBeenCalled();

    await user.clear(nameInput);
    await user.type(nameInput, 'valid-job');

    // 3. Empty key validation in JsonPayloadEditor blocks submission
    await user.click(screen.getByRole('button', { name: /add parameter/i }));
    await user.click(screen.getByRole('button', { name: /submit job/i }));
    expect(await screen.findByText('Key cannot be empty')).toBeInTheDocument();
    expect(screen.getByText(/payload has validation errors: key cannot be empty/i)).toBeInTheDocument();
    expect(postSpy).not.toHaveBeenCalled();

    // 4. Duplicate key validation blocks submission
    const newKeyInput = screen.getByLabelText('Key for row 5');
    await user.type(newKeyInput, 'source');
    await user.click(screen.getByRole('button', { name: /submit job/i }));
    expect(await screen.findAllByText('Duplicate key "source"')).toHaveLength(2);
    expect(postSpy).not.toHaveBeenCalled();

    // Delete duplicate row and enter invalid number -> blocks submission
    const duplicateDeleteButtons = screen.getAllByRole('button', { name: /delete source/i });
    expect(duplicateDeleteButtons).toHaveLength(2);
    await user.click(duplicateDeleteButtons[1]!);
    const recordCountInput = screen.getByLabelText('Value for recordCount');
    await user.clear(recordCountInput);
    await user.type(recordCountInput, 'abc');
    await user.click(screen.getByRole('button', { name: /submit job/i }));
    expect(await screen.findByText('Invalid number value for "recordCount"')).toBeInTheDocument();
    expect(postSpy).not.toHaveBeenCalled();

    // 5. Past DELAYED timestamp blocks submission even when payload is fixed
    await user.clear(recordCountInput);
    await user.type(recordCountInput, '512');
    await user.selectOptions(screen.getByLabelText(/schedule type/i), 'DELAYED');
    await user.type(screen.getByLabelText(/scheduled at/i), '2020-01-01T10:00');
    await user.click(screen.getByRole('button', { name: /submit job/i }));
    expect(
      await screen.findByText('Scheduled time must be strictly in the future'),
    ).toBeInTheDocument();
    expect(postSpy).not.toHaveBeenCalled();

    // Correct schedule back to IMMEDIATE and verify submission sends the corrected latest payload
    await user.selectOptions(screen.getByLabelText(/schedule type/i), 'IMMEDIATE');
    await user.click(screen.getByRole('button', { name: /submit job/i }));
    expect(await screen.findByText('Job created')).toBeInTheDocument();
    expect(postSpy).toHaveBeenCalledTimes(1);
    expect(capturedBody).toMatchObject({
      name: 'valid-job',
      payload: {
        source: 'orders-db',
        destination: 'analytics-warehouse',
        recordCount: 512,
        batchSize: 100,
      },
    });
  });

  it('switches job-type templates, supports Reset template, nested objects/arrays, and submits structured payload object', async () => {
    const user = userEvent.setup();
    let capturedBody: CreateJobRequest | null = null;

    server.use(
      http.post('/api/v1/jobs', async ({ request }) => {
        capturedBody = (await request.json()) as CreateJobRequest;
        return HttpResponse.json(
          {
            id: 'webhook-job-id',
            scheduleId: null,
            name: capturedBody.name,
            jobType: capturedBody.jobType,
            priority: 'NORMAL',
            status: 'QUEUED',
            scheduleType: 'IMMEDIATE',
            scheduledAt: null,
            nextRunAt: null,
            maxRetries: 3,
            retryCount: 0,
            timeoutMs: 300000,
            idempotencyKey: null,
            payload: capturedBody.payload ?? {},
            createdAt: '2026-12-10T10:00:00Z',
            updatedAt: '2026-12-10T10:00:00Z',
          },
          { status: 201 },
        );
      }),
    );

    renderJobsWithCreate();
    await user.click(await screen.findByRole('button', { name: /create job/i }));
    const dialog = screen.getByRole('dialog');
    await user.type(within(dialog).getByLabelText(/job name/i), 'webhook-dispatch');

    // Switch to REPORT_GENERATION while clean -> loads report template
    await user.selectOptions(within(dialog).getByLabelText(/job type/i), 'REPORT_GENERATION');
    expect(within(dialog).getByLabelText('Value for reportType')).toHaveValue(
      'daily-reconciliation',
    );

    // Switch to HTTP_WEBHOOK while clean -> loads webhook template including nested body.event
    await user.selectOptions(within(dialog).getByLabelText(/job type/i), 'HTTP_WEBHOOK');
    expect(within(dialog).getByLabelText('Value for url')).toHaveValue(
      'https://example.com/webhooks/runweave',
    );
    expect(within(dialog).getByLabelText('Value for event')).toHaveValue('order.created');

    // Edit nested object value, then switch type -> dirty edits must be preserved
    await user.clear(within(dialog).getByLabelText('Value for event'));
    await user.type(within(dialog).getByLabelText('Value for event'), 'invoice.paid');
    await user.selectOptions(within(dialog).getByLabelText(/job type/i), 'DATA_SYNC');
    expect(within(dialog).getByLabelText('Value for event')).toHaveValue('invoice.paid');

    // Reset template restores DATA_SYNC defaults
    await user.click(within(dialog).getByRole('button', { name: /reset template/i }));
    expect(within(dialog).getByLabelText('Value for source')).toHaveValue('orders-db');
    expect(within(dialog).getByLabelText('Value for recordCount')).toHaveValue('250');

    // Switch back to HTTP_WEBHOOK after reset, add nested array + boolean, then submit
    await user.selectOptions(within(dialog).getByLabelText(/job type/i), 'HTTP_WEBHOOK');
    await user.click(within(dialog).getByRole('button', { name: /add parameter/i }));
    await user.type(within(dialog).getByLabelText('Key for row 5'), 'retriesEnabled');
    await user.selectOptions(within(dialog).getByLabelText('Type for retriesEnabled'), 'boolean');
    await user.selectOptions(within(dialog).getByLabelText('Value for retriesEnabled'), 'true');

    await user.click(within(dialog).getByRole('button', { name: /add parameter/i }));
    await user.type(within(dialog).getByLabelText('Key for row 6'), 'tags');
    await user.selectOptions(within(dialog).getByLabelText('Type for tags'), 'array');
    await user.click(within(dialog).getByRole('button', { name: /add item to tags/i }));
    await user.type(within(dialog).getByLabelText('Value for tags[0]'), 'urgent');

    await user.click(within(dialog).getByRole('button', { name: /submit job/i }));
    expect(await screen.findByText('Job created')).toBeInTheDocument();

    expect(capturedBody).toMatchObject({
      name: 'webhook-dispatch',
      jobType: 'HTTP_WEBHOOK',
      payload: {
        url: 'https://example.com/webhooks/runweave',
        method: 'POST',
        body: { event: 'order.created' },
        retriesEnabled: true,
        tags: ['urgent'],
      },
    });
  });

  it('6, 8 & 13. submits valid IMMEDIATE job with Idempotency-Key, invalidates queries, and shows toast', async () => {
    const user = userEvent.setup();
    let capturedKey: string | null = null;
    let capturedBody: CreateJobRequest | null = null;

    server.use(
      http.post('/api/v1/jobs', async ({ request }) => {
        capturedKey = request.headers.get('Idempotency-Key');
        capturedBody = (await request.json()) as CreateJobRequest;
        return HttpResponse.json(
          {
            id: 'new-job-id',
            scheduleId: null,
            name: capturedBody.name,
            jobType: capturedBody.jobType,
            priority: capturedBody.priority ?? 'NORMAL',
            status: 'QUEUED',
            scheduleType: 'IMMEDIATE',
            scheduledAt: null,
            nextRunAt: null,
            maxRetries: 3,
            retryCount: 0,
            timeoutMs: 300000,
            idempotencyKey: capturedKey,
            payload: capturedBody.payload ?? {},
            createdAt: '2026-12-10T10:00:00Z',
            updatedAt: '2026-12-10T10:00:00Z',
          },
          { status: 201 },
        );
      }),
    );

    const { queryClient } = renderJobsWithCreate();
    const invalidateSpy = vi.spyOn(queryClient, 'invalidateQueries');

    await user.click(await screen.findByRole('button', { name: /create job/i }));
    await user.type(screen.getByLabelText(/job name/i), 'immediate-sync');
    await user.click(screen.getByRole('button', { name: /submit job/i }));

    expect(await screen.findByText('Job created')).toBeInTheDocument();
    expect(capturedKey).toMatch(
      /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i,
    );
    expect(capturedBody).toMatchObject({
      name: 'immediate-sync',
      jobType: 'DATA_SYNC',
      scheduleType: 'IMMEDIATE',
    });
    expect((capturedBody as CreateJobRequest | null)?.scheduledAt).toBeUndefined();
    expect(invalidateSpy).toHaveBeenCalled();
  });

  it('7 & 9. submits valid DELAYED job with ISO-8601 UTC scheduledAt', async () => {
    const user = userEvent.setup();
    let capturedBody: CreateJobRequest | null = null;

    server.use(
      http.post('/api/v1/jobs', async ({ request }) => {
        capturedBody = (await request.json()) as CreateJobRequest;
        return HttpResponse.json(
          {
            id: 'delayed-job-id',
            scheduleId: null,
            name: capturedBody.name,
            jobType: capturedBody.jobType,
            priority: 'NORMAL',
            status: 'PENDING',
            scheduleType: 'DELAYED',
            scheduledAt: capturedBody.scheduledAt ?? null,
            nextRunAt: capturedBody.scheduledAt ?? null,
            maxRetries: 3,
            retryCount: 0,
            timeoutMs: 300000,
            idempotencyKey: null,
            payload: {},
            createdAt: '2026-12-10T10:00:00Z',
            updatedAt: '2026-12-10T10:00:00Z',
          },
          { status: 201 },
        );
      }),
    );

    renderJobsWithCreate();
    await user.click(await screen.findByRole('button', { name: /create job/i }));
    await user.type(screen.getByLabelText(/job name/i), 'delayed-sync');
    await user.selectOptions(screen.getByLabelText(/schedule type/i), 'DELAYED');

    const futureLocal = '2099-06-15T14:30';
    const expectedIso = new Date(futureLocal).toISOString();
    await user.type(screen.getByLabelText(/scheduled at/i), futureLocal);
    await user.click(screen.getByRole('button', { name: /submit job/i }));

    await waitFor(() => expect(capturedBody).not.toBeNull());
    expect((capturedBody as unknown as CreateJobRequest).scheduledAt).toBe(expectedIso);
    expect((capturedBody as unknown as CreateJobRequest).scheduledAt).toMatch(/Z$/);
  });

  it('10, 11 & 12. reuses Idempotency-Key on identical retry, rotates key on changed payload, and maps backend field errors', async () => {
    const user = userEvent.setup();
    const keys: string[] = [];
    let attempt = 0;

    server.use(
      http.post('/api/v1/jobs', async ({ request }) => {
        attempt += 1;
        keys.push(request.headers.get('Idempotency-Key') ?? '');
        if (attempt <= 2) {
          return HttpResponse.json(
            {
              type: 'https://runweave.io/errors/validation-failed',
              title: 'Validation Failed',
              status: 400,
              detail: 'Request validation failed',
              errors: { name: 'name rejected by backend' },
            },
            { status: 400 },
          );
        }
        return HttpResponse.json(
          {
            id: 'ok-id',
            scheduleId: null,
            name: 'updated-name',
            jobType: 'DATA_SYNC',
            priority: 'NORMAL',
            status: 'QUEUED',
            scheduleType: 'IMMEDIATE',
            scheduledAt: null,
            nextRunAt: null,
            maxRetries: 3,
            retryCount: 0,
            timeoutMs: 300000,
            idempotencyKey: keys[2] ?? null,
            payload: {},
            createdAt: '2026-12-10T10:00:00Z',
            updatedAt: '2026-12-10T10:00:00Z',
          },
          { status: 201 },
        );
      }),
    );

    renderJobsWithCreate();
    await user.click(await screen.findByRole('button', { name: /create job/i }));
    await user.type(screen.getByLabelText(/job name/i), 'initial-name');

    // First submit -> fails with mapped field error
    await user.click(screen.getByRole('button', { name: /submit job/i }));
    expect(await screen.findByText('name rejected by backend')).toBeInTheDocument();

    // Retry identical payload -> must reuse exact same Idempotency-Key
    await user.click(screen.getByRole('button', { name: /submit job/i }));
    await waitFor(() => expect(keys).toHaveLength(2));
    expect(keys[1]).toBe(keys[0]);

    // Modify payload -> must generate a NEW Idempotency-Key
    const nameInput = screen.getByLabelText(/job name/i);
    await user.clear(nameInput);
    await user.type(nameInput, 'updated-name');
    await user.click(screen.getByRole('button', { name: /submit job/i }));

    expect(await screen.findByText('Job created')).toBeInTheDocument();
    expect(keys).toHaveLength(3);
    expect(keys[2]).not.toBe(keys[0]);
  });
});

