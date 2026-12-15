import { QueryClientProvider } from '@tanstack/react-query';
import { render, screen, waitFor } from '@testing-library/react';
import { http, HttpResponse } from 'msw';
import { MemoryRouter, useLocation } from 'react-router-dom';
import { describe, expect, it, vi } from 'vitest';
import { AppRoutes, createAppQueryClient } from '../App';
import {
  ApiProblemError,
  apiRequest,
  getAccessToken,
  getStoredRefreshToken,
  REFRESH_TOKEN_STORAGE_KEY,
  setAuthTokens,
} from '../api/client';
import { AuthProvider } from '../auth/AuthContext';
import { ToastProvider } from '../components/ui';
import { createDeferred, server, USER_PROFILE } from './mswHandlers';

describe('API Client, Single-Flight Refresh & ProblemDetail Errors', () => {
  it('8, 9, 10 & 11. deduplicates three concurrent 401s into one refresh and replays each request once', async () => {
    setAuthTokens('expired-access', 'refresh-initial');
    let refreshCount = 0;
    const callCounts: Record<string, number> = { '/v1/a': 0, '/v1/b': 0, '/v1/c': 0 };
    const refreshDeferred = createDeferred<Response>();

    server.use(
      http.get('/api/v1/a', ({ request }) => {
        callCounts['/v1/a'] = (callCounts['/v1/a'] ?? 0) + 1;
        if (request.headers.get('Authorization') === 'Bearer fresh-access') {
          return HttpResponse.json({ ok: 'a' });
        }
        return HttpResponse.json({ status: 401, detail: 'Expired' }, { status: 401 });
      }),
      http.get('/api/v1/b', ({ request }) => {
        callCounts['/v1/b'] = (callCounts['/v1/b'] ?? 0) + 1;
        if (request.headers.get('Authorization') === 'Bearer fresh-access') {
          return HttpResponse.json({ ok: 'b' });
        }
        return HttpResponse.json({ status: 401, detail: 'Expired' }, { status: 401 });
      }),
      http.get('/api/v1/c', ({ request }) => {
        callCounts['/v1/c'] = (callCounts['/v1/c'] ?? 0) + 1;
        if (request.headers.get('Authorization') === 'Bearer fresh-access') {
          return HttpResponse.json({ ok: 'c' });
        }
        return HttpResponse.json({ status: 401, detail: 'Expired' }, { status: 401 });
      }),
      http.post('/api/v1/auth/refresh', () => {
        refreshCount += 1;
        return refreshDeferred.promise;
      }),
    );

    const p1 = apiRequest<{ ok: string }>('/v1/a');
    const p2 = apiRequest<{ ok: string }>('/v1/b');
    const p3 = apiRequest<{ ok: string }>('/v1/c');

    await waitFor(() => expect(refreshCount).toBe(1));

    refreshDeferred.resolve(
      HttpResponse.json({
        accessToken: 'fresh-access',
        refreshToken: 'refresh-rotated',
        tokenType: 'Bearer',
        expiresInSeconds: 900,
        user: USER_PROFILE,
      }),
    );

    const results = await Promise.all([p1, p2, p3]);
    expect(results).toEqual([{ ok: 'a' }, { ok: 'b' }, { ok: 'c' }]);
    expect(refreshCount).toBe(1);
    expect(getAccessToken()).toBe('fresh-access');
    expect(getStoredRefreshToken()).toBe('refresh-rotated');
    expect(callCounts['/v1/a']).toBe(2);
    expect(callCounts['/v1/b']).toBe(2);
    expect(callCounts['/v1/c']).toBe(2);
  });

  it('12, 13 & 14. refresh failure clears auth, clears Query cache, and redirects preserving intended route', async () => {
    window.sessionStorage.setItem(REFRESH_TOKEN_STORAGE_KEY, 'valid-on-boot');
    let refreshCalls = 0;

    server.use(
      http.post('/api/v1/auth/refresh', () => {
        refreshCalls += 1;
        if (refreshCalls === 1) {
          return HttpResponse.json({
            accessToken: 'access-1',
            refreshToken: 'refresh-2',
            tokenType: 'Bearer',
            expiresInSeconds: 900,
            user: USER_PROFILE,
          });
        }
        return HttpResponse.json({ status: 401, detail: 'Refresh revoked' }, { status: 401 });
      }),
      http.get('/api/v1/auth/me', () => HttpResponse.json(USER_PROFILE)),
      http.get('/api/v1/protected-resource', () =>
        HttpResponse.json({ status: 401, detail: 'Token expired' }, { status: 401 }),
      ),
    );

    function LocationProbe() {
      const loc = useLocation();
      const from = (loc.state as { from?: { pathname?: string } } | null)?.from?.pathname ?? '';
      return <div data-testid="location-from">{from}</div>;
    }

    const queryClient = createAppQueryClient();
    const clearSpy = vi.spyOn(queryClient, 'clear');

    render(
      <QueryClientProvider client={queryClient}>
        <MemoryRouter initialEntries={['/jobs']}>
          <ToastProvider>
            <AuthProvider>
              <AppRoutes />
              <LocationProbe />
            </AuthProvider>
          </ToastProvider>
        </MemoryRouter>
      </QueryClientProvider>,
    );

    expect(await screen.findByRole('heading', { name: 'Jobs' })).toBeInTheDocument();

    await expect(apiRequest('/v1/protected-resource')).rejects.toBeInstanceOf(ApiProblemError);

    expect(await screen.findByRole('button', { name: /sign in/i })).toBeInTheDocument();
    expect(screen.getByTestId('location-from')).toHaveTextContent('/jobs');
    expect(getAccessToken()).toBeNull();
    expect(getStoredRefreshToken()).toBeNull();
    expect(clearSpy).toHaveBeenCalled();
  });

  it('21, 22, 23, 24 & 25. parses ProblemDetail, validation errors, 429 Retry-After, 204 No Content, and network errors', async () => {
    server.use(
      http.post('/api/v1/jobs', () =>
        HttpResponse.json(
          {
            type: 'https://runweave.io/errors/validation-failed',
            title: 'Validation Failed',
            status: 400,
            detail: 'Request validation failed',
            errors: { name: 'must not be blank' },
          },
          { status: 400 },
        ),
      ),
      http.get('/api/v1/rate-limited', () =>
        HttpResponse.json(
          {
            type: 'https://runweave.io/errors/rate-limit-exceeded',
            title: 'Too Many Requests',
            status: 429,
            detail: 'Rate limit exceeded',
          },
          { status: 429, headers: { 'Retry-After': '42' } },
        ),
      ),
      http.delete('/api/v1/schedules/1', () => new HttpResponse(null, { status: 204 })),
      http.get('/api/v1/network-fail', () => HttpResponse.error()),
    );

    // 21 & 22: RFC 7807 + validation errors
    await expect(apiRequest('/v1/jobs', { method: 'POST', body: {} })).rejects.toMatchObject({
      status: 400,
      title: 'Validation Failed',
      detail: 'Request validation failed',
      validationErrors: { name: 'must not be blank' },
    });

    // 23: HTTP 429 Retry-After
    await expect(apiRequest('/v1/rate-limited')).rejects.toMatchObject({
      status: 429,
      retryAfterSeconds: 42,
    });

    // 24: 204 No Content
    const deleteResult = await apiRequest<void>('/v1/schedules/1', { method: 'DELETE' });
    expect(deleteResult).toBeUndefined();

    // 25: Network error normalization
    await expect(apiRequest('/v1/network-fail')).rejects.toMatchObject({
      status: 0,
      title: 'Network Error',
      isNetworkError: true,
    });
  });
});

