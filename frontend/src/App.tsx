import { useState } from 'react';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { BrowserRouter, Route, Routes } from 'react-router-dom';
import { AuthProvider } from './auth/AuthContext';
import { LoginPage } from './auth/LoginPage';
import { RegisterPage } from './auth/RegisterPage';
import { RequireAuth, RequireRole } from './auth/RouteGuards';
import { AppShell } from './components/layout/AppShell';
import { ToastProvider } from './components/ui';
import { AppPlaygroundPage } from './pages/AppPlaygroundPage';
import { DashboardPage } from './pages/DashboardPage';
import { LandingPage } from './pages/LandingPage';
import { PlaygroundPage } from './pages/PlaygroundPage';
import { SchedulesPage } from './pages/SchedulesPage';
import { DlqPage } from './pages/admin/DlqPage';
import { OutboxPage } from './pages/admin/OutboxPage';
import { WorkersPage } from './pages/admin/WorkersPage';
import { ForbiddenPage } from './pages/errors/ForbiddenPage';
import { NotFoundPage } from './pages/errors/NotFoundPage';
import { ExecutionLogsPage } from './pages/jobs/ExecutionLogsPage';
import { JobDetailPage } from './pages/jobs/JobDetailPage';
import { JobsPage } from './pages/jobs/JobsPage';

export function createAppQueryClient() {
  return new QueryClient({
    defaultOptions: {
      queries: {
        retry: 1,
        refetchOnWindowFocus: false,
      },
    },
  });
}

export function AppRoutes() {
  return (
    <Routes>
      {/* Public routes */}
      <Route path="/" element={<LandingPage />} />
      <Route path="/playground" element={<PlaygroundPage />} />
      <Route path="/login" element={<LoginPage />} />
      <Route path="/register" element={<RegisterPage />} />
      <Route path="/welcome" element={<LoginPage />} />

      {/* Protected USER & ADMIN routes */}
      <Route element={<RequireAuth />}>
        <Route element={<AppShell />}>
          <Route path="/app" element={<DashboardPage />} />
          <Route path="/app/playground" element={<AppPlaygroundPage />} />
          <Route path="/jobs" element={<JobsPage />} />
          <Route path="/jobs/:jobId" element={<JobDetailPage />} />
          <Route path="/executions/:executionId/logs" element={<ExecutionLogsPage />} />
          <Route path="/schedules" element={<SchedulesPage />} />

          {/* ADMIN-only routes */}
          <Route element={<RequireRole role="ADMIN" />}>
            <Route path="/admin/overview" element={<DashboardPage forceAdmin />} />
            <Route path="/admin/workers" element={<WorkersPage />} />
            <Route path="/admin/dlq" element={<DlqPage />} />
            <Route path="/admin/outbox" element={<OutboxPage />} />
          </Route>
        </Route>
      </Route>

      {/* Error routes */}
      <Route path="/forbidden" element={<ForbiddenPage />} />
      <Route path="*" element={<NotFoundPage />} />
    </Routes>
  );
}

export function App() {
  const [queryClient] = useState(() => createAppQueryClient());

  return (
    <QueryClientProvider client={queryClient}>
      <BrowserRouter>
        <ToastProvider>
          <AuthProvider>
            <AppRoutes />
          </AuthProvider>
        </ToastProvider>
      </BrowserRouter>
    </QueryClientProvider>
  );
}

export default App;

