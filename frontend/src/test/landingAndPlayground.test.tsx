import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { render, screen } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { http, HttpResponse } from 'msw';
import { MemoryRouter } from 'react-router-dom';
import { describe, expect, it } from 'vitest';
import { AppRoutes } from '../App';
import { AuthProvider } from '../auth/AuthContext';
import { ToastProvider } from '../components/ui';
import { server } from './mswHandlers';

function renderPublicRoute(initialEntries: string[] = ['/']) {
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

describe('Public Landing Page (/) and Interactive Playground (/playground)', () => {
  it('renders public landing page at / with navigation, hero, architecture, features, preview, docs, FAQ, and footer', async () => {
    renderPublicRoute(['/']);

    expect(
      await screen.findByRole('heading', {
        name: /deterministic job orchestration built on postgresql and redis/i,
      }),
    ).toBeInTheDocument();

    // Navigation items
    expect(screen.getAllByText('RunWeave').length).toBeGreaterThan(0);
    expect(screen.getAllByRole('link', { name: 'Features' }).length).toBeGreaterThan(0);
    expect(screen.getAllByRole('link', { name: 'Architecture' }).length).toBeGreaterThan(0);
    expect(screen.getAllByRole('link', { name: 'Playground' }).length).toBeGreaterThan(0);
    expect(screen.getAllByRole('link', { name: 'Documentation' }).length).toBeGreaterThan(0);
    expect(screen.getAllByRole('link', { name: 'Sign In' }).length).toBeGreaterThan(0);
    expect(screen.getAllByRole('link', { name: 'Get Started' }).length).toBeGreaterThan(0);

    // Architecture visualization
    expect(
      screen.getByRole('heading', { name: /API → Scheduler → Queue → Workers → Results/i }),
    ).toBeInTheDocument();

    // Features
    expect(screen.getByRole('heading', { name: 'Job Scheduling' })).toBeInTheDocument();
    expect(screen.getByRole('heading', { name: 'Retries & Backoff' })).toBeInTheDocument();
    expect(screen.getByRole('heading', { name: 'Execution Tracking' })).toBeInTheDocument();
    expect(screen.getByRole('heading', { name: 'Worker Coordination' })).toBeInTheDocument();
    expect(screen.getByRole('heading', { name: 'Reliability & Security' })).toBeInTheDocument();

    // Illustrative worker playground preview
    expect(screen.getByText(/SIMULATED PREVIEW · NO LIVE BACKEND/i)).toBeInTheDocument();

    // Documentation & FAQ
    expect(screen.getByRole('heading', { name: 'Clean REST contracts' })).toBeInTheDocument();
    expect(screen.getByRole('heading', { name: 'Operational details' })).toBeInTheDocument();
    expect(screen.getByText(/"format": "PDF"/)).toBeInTheDocument();
  });

  it('connects Sign In and Get Started to existing /login and /register auth flows', async () => {
    const user = userEvent.setup();
    renderPublicRoute(['/']);

    const signInLinks = await screen.findAllByRole('link', { name: 'Sign In' });
    await user.click(signInLinks[0]!);
    expect(
      await screen.findByRole('heading', { name: /distributed job orchestration control plane/i }),
    ).toBeInTheDocument();

    await user.click(screen.getByRole('link', { name: /create operator account/i }));
    expect(
      await screen.findByRole('heading', { name: /create operator account/i }),
    ).toBeInTheDocument();
  });

  it('navigates to /playground and runs local worker simulation with zero backend calls', async () => {
    const user = userEvent.setup();
    let backendCalled = false;
    server.use(
      http.all('/api/v1/workers*', () => {
        backendCalled = true;
        return HttpResponse.json({});
      }),
      http.all('/api/v1/jobs*', () => {
        backendCalled = true;
        return HttpResponse.json({});
      }),
    );

    renderPublicRoute(['/']);

    const playgroundLinks = await screen.findAllByRole('link', { name: 'Playground' });
    await user.click(playgroundLinks[0]!);

    expect(
      await screen.findByText(/Demo Simulation \(Anonymous\) — Not Connected to Live Backend Workers/i),
    ).toBeInTheDocument();

    expect(screen.getByTestId('playground-worker-02')).toHaveTextContent('ACTIVE');
    await user.click(screen.getByRole('button', { name: /simulate worker crash/i }));

    expect(screen.getByTestId('playground-worker-02')).toHaveTextContent('OFFLINE');
    expect(screen.getByTestId('playground-worker-03')).toHaveTextContent('FAILOVER TARGET');
    expect(screen.getByTestId('playground-trace')).toHaveTextContent('epoch 16');
    expect(backendCalled).toBe(false);
  });
});
