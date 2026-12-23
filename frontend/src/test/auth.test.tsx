import { QueryClientProvider } from '@tanstack/react-query';
import { act, render, screen } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { http, HttpResponse } from 'msw';
import { StrictMode } from 'react';
import { MemoryRouter } from 'react-router-dom';
import { describe, expect, it, vi } from 'vitest';
import { App, AppRoutes, createAppQueryClient } from '../App';
import {
  getAccessToken,
  getStoredRefreshToken,
  REFRESH_TOKEN_STORAGE_KEY,
  setAuthTokens,
} from '../api/client';
import { AUTH_BROADCAST_CHANNEL, AuthProvider } from '../auth/AuthContext';
import { ToastProvider } from '../components/ui';
import { createDeferred, server, USER_PROFILE, USER_SUMMARY } from './mswHandlers';

function renderApp(initialEntries: string[] = ['/']) {
  const queryClient = createAppQueryClient();
  const utils = render(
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
  return { ...utils, queryClient };
}

describe('Authentication, Bootstrap, Logout & Cross-Tab Invalidation', () => {
  it('1. logs in successfully and navigates to dashboard', async () => {
    const user = userEvent.setup();
    server.use(
      http.post('/api/v1/auth/login', async () =>
        HttpResponse.json({
          accessToken: 'access-1',
          refreshToken: 'refresh-1',
          tokenType: 'Bearer',
          expiresInSeconds: 900,
          user: USER_PROFILE,
        }),
      ),
    );

    renderApp(['/login']);
    await user.type(screen.getByLabelText(/email/i), 'user@runweave.io');
    await user.type(screen.getByLabelText(/password/i), 'secret1234');
    await user.click(screen.getByRole('button', { name: /sign in/i }));

    expect(await screen.findByText(/workspace dashboard/i)).toBeInTheDocument();
    expect(getAccessToken()).toBe('access-1');
    expect(getStoredRefreshToken()).toBe('refresh-1');
  });

  it('2. renders RFC 7807 error banner on login failure', async () => {
    const user = userEvent.setup();
    server.use(
      http.post('/api/v1/auth/login', () =>
        HttpResponse.json(
          {
            type: 'https://runweave.io/errors/unauthorized',
            title: 'Unauthorized',
            status: 401,
            detail: 'Invalid email or password',
          },
          { status: 401 },
        ),
      ),
    );

    renderApp(['/login']);
    await user.type(screen.getByLabelText(/email/i), 'bad@runweave.io');
    await user.type(screen.getByLabelText(/password/i), 'wrongpass');
    await user.click(screen.getByRole('button', { name: /sign in/i }));

    expect(await screen.findByText('Invalid email or password')).toBeInTheDocument();
  });

  it('3. displays backend field validation errors on registration', async () => {
    const user = userEvent.setup();
    server.use(
      http.post('/api/v1/auth/register', () =>
        HttpResponse.json(
          {
            type: 'https://runweave.io/errors/validation-failed',
            title: 'Validation Failed',
            status: 400,
            detail: 'Request validation failed',
            errors: {
              email: 'must be a well-formed email address',
              password: 'size must be between 8 and 100',
            },
          },
          { status: 400 },
        ),
      ),
    );

    renderApp(['/register']);
    await user.type(screen.getByLabelText(/full name/i), 'Ada');
    await user.type(screen.getByLabelText(/email/i), 'not-an-email');
    await user.type(screen.getByLabelText(/password/i), 'short');
    await user.click(screen.getByRole('button', { name: /register/i }));

    expect(await screen.findByText('must be a well-formed email address')).toBeInTheDocument();
    expect(screen.getByText('size must be between 8 and 100')).toBeInTheDocument();
  });

  it('4 & 5. completes bootstrap immediately as unauthenticated when no refresh token exists', async () => {
    renderApp(['/app']);
    expect(await screen.findByRole('button', { name: /sign in/i })).toBeInTheDocument();
  });

  it('6 & 7. bootstraps with existing refresh token via /auth/refresh + /auth/me without premature redirect', async () => {
    window.sessionStorage.setItem(REFRESH_TOKEN_STORAGE_KEY, 'stored-refresh-0');
    const refreshDeferred = createDeferred<Response>();

    server.use(
      http.post('/api/v1/auth/refresh', () => refreshDeferred.promise),
      http.get('/api/v1/auth/me', ({ request }) => {
        expect(request.headers.get('Authorization')).toBe('Bearer access-boot');
        return HttpResponse.json(USER_PROFILE);
      }),
    );

    renderApp(['/jobs']);

    // While bootstrap is in flight, RequireAuth shows loading gate and does NOT redirect to /login
    expect(screen.getByText(/verifying session/i)).toBeInTheDocument();
    expect(screen.queryByRole('button', { name: /sign in/i })).not.toBeInTheDocument();

    refreshDeferred.resolve(
      HttpResponse.json({
        accessToken: 'access-boot',
        refreshToken: 'refresh-boot-rotated',
        tokenType: 'Bearer',
        expiresInSeconds: 900,
        user: USER_PROFILE,
      }),
    );

    expect(await screen.findByRole('heading', { name: 'Jobs' })).toBeInTheDocument();
    expect(getStoredRefreshToken()).toBe('refresh-boot-rotated');
    expect(getAccessToken()).toBe('access-boot');
  });

  it('15 & 16. logout invokes backend revocation and clears local state even when backend returns 500', async () => {
    const user = userEvent.setup();
    let logoutCalled = false;
    window.sessionStorage.setItem(REFRESH_TOKEN_STORAGE_KEY, 'refresh-logout');
    server.use(
      http.post('/api/v1/auth/refresh', () =>
        HttpResponse.json({
          accessToken: 'access-logout',
          refreshToken: 'refresh-logout-2',
          tokenType: 'Bearer',
          expiresInSeconds: 900,
          user: USER_PROFILE,
        }),
      ),
      http.get('/api/v1/auth/me', () => HttpResponse.json(USER_PROFILE)),
      http.post('/api/v1/auth/logout', async ({ request }) => {
        const body = (await request.json()) as { refreshToken: string };
        expect(body.refreshToken).toBe('refresh-logout-2');
        logoutCalled = true;
        return HttpResponse.json({ status: 500, detail: 'Internal Error' }, { status: 500 });
      }),
    );

    const { queryClient } = renderApp(['/app']);
    expect(await screen.findByText(/workspace dashboard/i)).toBeInTheDocument();
    const clearSpy = vi.spyOn(queryClient, 'clear');

    await user.click(screen.getByRole('button', { name: /sign out/i }));

    expect(await screen.findByRole('button', { name: /sign in/i })).toBeInTheDocument();
    expect(logoutCalled).toBe(true);
    expect(getAccessToken()).toBeNull();
    expect(getStoredRefreshToken()).toBeNull();
    expect(clearSpy).toHaveBeenCalled();
  });

  it('17, 18, 19 & 20. BroadcastChannel handles LOGOUT / SESSION_INVALIDATED without tokens and closes on unmount', async () => {
    const postedMessages: unknown[] = [];
    const listeners = new Set<(ev: MessageEvent) => void>();
    const closeSpy = vi.fn();

    class MockBroadcastChannel {
      name: string;
      constructor(name: string) {
        this.name = name;
      }
      postMessage(msg: unknown) {
        postedMessages.push(msg);
      }
      addEventListener(_type: string, cb: (ev: MessageEvent) => void) {
        listeners.add(cb);
      }
      removeEventListener(_type: string, cb: (ev: MessageEvent) => void) {
        listeners.delete(cb);
      }
      close() {
        closeSpy();
      }
    }

    vi.stubGlobal('BroadcastChannel', MockBroadcastChannel);

    try {
      setAuthTokens('access-tab', 'refresh-tab');
      server.use(
        http.post('/api/v1/auth/refresh', () =>
          HttpResponse.json({
            accessToken: 'access-tab-2',
            refreshToken: 'refresh-tab-2',
            tokenType: 'Bearer',
            expiresInSeconds: 900,
            user: USER_PROFILE,
          }),
        ),
        http.get('/api/v1/auth/me', () => HttpResponse.json(USER_PROFILE)),
      );

      const { unmount, queryClient } = renderApp(['/app']);
      expect(await screen.findByText(/workspace dashboard/i)).toBeInTheDocument();
      const clearSpy = vi.spyOn(queryClient, 'clear');

      // Simulate receiving SESSION_INVALIDATED from another tab
      act(() => {
        for (const cb of listeners) {
          cb(new MessageEvent('message', { data: { type: 'SESSION_INVALIDATED' } }));
        }
      });

      expect(await screen.findByRole('button', { name: /sign in/i })).toBeInTheDocument();
      expect(getAccessToken()).toBeNull();
      expect(getStoredRefreshToken()).toBeNull();
      expect(clearSpy).toHaveBeenCalled();

      // Also verify LOGOUT event from another tab clears state
      setAuthTokens('access-tab-3', 'refresh-tab-3');
      act(() => {
        for (const cb of listeners) {
          cb(new MessageEvent('message', { data: { type: 'LOGOUT' } }));
        }
      });
      expect(getAccessToken()).toBeNull();
      expect(getStoredRefreshToken()).toBeNull();

      // Verify no tokens or credentials are ever posted on BroadcastChannel
      expect(AUTH_BROADCAST_CHANNEL).toBe('runweave-auth');
      for (const msg of postedMessages) {
        expect(JSON.stringify(msg)).not.toContain('access-');
        expect(JSON.stringify(msg)).not.toContain('refresh-');
      }

      unmount();
      expect(closeSpy).toHaveBeenCalledTimes(1);
    } finally {
      vi.unstubAllGlobals();
    }
  });

  it('21. preserves a single stable QueryClient instance under React.StrictMode across rerenders while clearing cache on user switch', async () => {
    const user = userEvent.setup();
    let summaryFetches = 0;
    let activeTenant = 'user-a';

    window.history.replaceState({}, '', '/login');
    server.use(
      http.post('/api/v1/auth/login', async ({ request }) => {
        const body = (await request.json()) as { email: string };
        activeTenant = body.email.startsWith('userb') ? 'user-b' : 'user-a';
        const profile =
          activeTenant === 'user-b'
            ? { ...USER_PROFILE, id: 'user-id-2', email: 'userb@runweave.io', fullName: 'User B' }
            : USER_PROFILE;
        return HttpResponse.json({
          accessToken: `access-${activeTenant}`,
          refreshToken: `refresh-${activeTenant}`,
          tokenType: 'Bearer',
          expiresInSeconds: 900,
          user: profile,
        });
      }),
      http.post('/api/v1/auth/logout', () => new HttpResponse(null, { status: 204 })),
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
      http.get('/api/v1/dashboard/summary', () => {
        summaryFetches += 1;
        return HttpResponse.json(
          activeTenant === 'user-b'
            ? { ...USER_SUMMARY, totalJobs: 999 }
            : { ...USER_SUMMARY, totalJobs: 777 },
        );
      }),
    );

    const { rerender } = render(
      <StrictMode>
        <App />
      </StrictMode>,
    );

    await user.type(await screen.findByLabelText(/email/i), 'user@runweave.io');
    await user.type(screen.getByLabelText(/password/i), 'secret1234');
    await user.click(screen.getByRole('button', { name: /sign in/i }));

    expect(await screen.findByText(/workspace dashboard/i)).toBeInTheDocument();
    expect(await screen.findByText('777')).toBeInTheDocument();
    expect(summaryFetches).toBe(1);

    // Re-rendering <App /> inside StrictMode must reuse the same QueryClient (no cache loss or refetch)
    rerender(
      <StrictMode>
        <App />
      </StrictMode>,
    );
    expect(screen.getByText('777')).toBeInTheDocument();
    expect(summaryFetches).toBe(1);

    // Signing out and back in as a different user must clear the shared QueryClient cache cleanly
    await user.click(screen.getByRole('button', { name: /sign out/i }));
    await user.type(await screen.findByLabelText(/email/i), 'userb@runweave.io');
    await user.type(screen.getByLabelText(/password/i), 'secret1234');
    await user.click(screen.getByRole('button', { name: /sign in/i }));

    expect(await screen.findByText('999')).toBeInTheDocument();
    expect(screen.queryByText('777')).not.toBeInTheDocument();
    expect(summaryFetches).toBe(2);
  }, 15000);
});

