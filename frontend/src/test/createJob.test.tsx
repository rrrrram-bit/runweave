import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { render, screen, waitFor } from '@testing-library/react';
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
  it('1, 2, 3, 4 & 5. validates name, >200 char name, invalid JSON, non-object JSON, and past DELAYED timestamp', async () => {
    const user = userEvent.setup();
    renderJobsWithCreate();

    await user.click(await screen.findByRole('button', { name: /create job/i }));

    // 1. Missing name
    await user.click(screen.getByRole('button', { name: /submit job/i }));
    expect(await screen.findByText('Job name is required')).toBeInTheDocument();

    // 2. Name > 200 chars (bypass maxLength attribute by typing or pasting; test via value > 200)
    const nameInput = screen.getByLabelText(/job name/i) as HTMLInputElement;
    nameInput.removeAttribute('maxLength');
    await user.clear(nameInput);
    await user.click(nameInput);
    await user.paste('a'.repeat(201));
    await user.click(screen.getByRole('button', { name: /submit job/i }));
    expect(await screen.findByText('Job name must not exceed 200 characters')).toBeInTheDocument();

    await user.clear(nameInput);
    await user.type(nameInput, 'valid-job');

    // 3. Invalid JSON
    const payloadInput = screen.getByLabelText(/payload/i);
    await user.clear(payloadInput);
    await user.click(payloadInput);
    await user.paste('{not-json');
    await user.click(screen.getByRole('button', { name: /submit job/i }));
    expect(await screen.findByText('Payload must be valid JSON')).toBeInTheDocument();

    // 4. Non-object JSON (array)
    await user.clear(payloadInput);
    await user.click(payloadInput);
    await user.paste('[1, 2, 3]');
    await user.click(screen.getByRole('button', { name: /submit job/i }));
    expect(await screen.findByText('Payload must be a JSON object')).toBeInTheDocument();

    // 5. Past DELAYED timestamp
    await user.clear(payloadInput);
    await user.click(payloadInput);
    await user.paste('{"source":"a","destination":"b"}');
    await user.selectOptions(screen.getByLabelText(/schedule type/i), 'DELAYED');
    await user.type(screen.getByLabelText(/scheduled at/i), '2020-01-01T10:00');
    await user.click(screen.getByRole('button', { name: /submit job/i }));
    expect(
      await screen.findByText('Scheduled time must be strictly in the future'),
    ).toBeInTheDocument();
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

