import { http, HttpResponse } from 'msw';
import { setupServer } from 'msw/node';
import type {
  AdminDashboardSummary,
  CreateScheduleRequest,
  ScheduleResponse,
  UserDashboardSummary,
  UserProfileResponse,
} from '../api/types';

export const USER_PROFILE: UserProfileResponse = {
  id: '11111111-1111-1111-1111-111111111111',
  email: 'user@runweave.io',
  fullName: 'Regular Operator',
  role: 'USER',
  createdAt: '2026-12-10T00:00:00Z',
};

export const ADMIN_PROFILE: UserProfileResponse = {
  id: '22222222-2222-2222-2222-222222222222',
  email: 'admin@runweave.io',
  fullName: 'Platform Admin',
  role: 'ADMIN',
  createdAt: '2026-12-10T00:00:00Z',
};

export const DEMO_PROFILE: UserProfileResponse = {
  id: '33333333-3333-3333-3333-333333333333',
  email: 'demo@runweave.local',
  fullName: 'Public Demo Operator',
  role: 'DEMO',
  createdAt: '2026-12-10T00:00:00Z',
};

export const USER_SUMMARY: UserDashboardSummary = {
  totalJobs: 12,
  jobCountsByStatus: {
    PENDING: 1,
    QUEUED: 2,
    RUNNING: 1,
    RETRY_SCHEDULED: 0,
    COMPLETED: 7,
    DEAD_LETTER: 1,
    CANCELLED: 0,
  },
  activeSchedules: 2,
  totalSchedules: 3,
};

export const ADMIN_SUMMARY: AdminDashboardSummary = {
  totalJobs: 42,
  jobCountsByStatus: {
    PENDING: 2,
    QUEUED: 5,
    RUNNING: 3,
    RETRY_SCHEDULED: 1,
    COMPLETED: 28,
    DEAD_LETTER: 2,
    CANCELLED: 1,
  },
  activeSchedules: 6,
  workers: {
    activeWorkers: 2,
    drainingWorkers: 1,
    offlineWorkers: 1,
    activeWorkerCapacity: 100,
    activeWorkerJobs: 3,
    availableCapacity: 97,
    drainingWorkerJobs: 1,
    offlineWorkerJobs: 0,
  },
  outbox: {
    countsByStatus: {
      PENDING: 2,
      PROCESSING: 1,
      PUBLISHED: 38,
      FAILED: 1,
    },
    oldestPendingAgeSeconds: 4,
  },
  unresolvedDlqCount: 2,
};

export function createDeferred<T>() {
  let resolve!: (value: T | PromiseLike<T>) => void;
  let reject!: (reason?: unknown) => void;
  const promise = new Promise<T>((res, rej) => {
    resolve = res;
    reject = rej;
  });
  return { promise, resolve, reject };
}

export const defaultHandlers = [
  http.get('/actuator/health', () => HttpResponse.json({ status: 'UP' })),
  http.get('/api/v1/dashboard/summary', () => HttpResponse.json(USER_SUMMARY)),
  http.get('/api/v1/admin/dashboard/summary', () => HttpResponse.json(ADMIN_SUMMARY)),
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
  http.get('/api/v1/schedules', () =>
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
  http.post('/api/v1/schedules', async ({ request }) => {
    const body = (await request.json()) as CreateScheduleRequest;
    const created: ScheduleResponse = {
      id: '33333333-3333-3333-3333-333333333333',
      name: body.name,
      jobType: body.jobType,
      priority: body.priority ?? 'NORMAL',
      cronExpression: body.cronExpression,
      timezone: body.timezone ?? 'UTC',
      misfirePolicy: body.misfirePolicy ?? 'FIRE_ONCE',
      maxRetries: body.maxRetries ?? 3,
      timeoutMs: body.timeoutMs ?? 300000,
      isActive: true,
      lastRunAt: null,
      nextRunAt: '2026-12-15T12:00:00Z',
      payload: body.payload ?? {},
      createdAt: '2026-12-15T10:00:00Z',
      updatedAt: '2026-12-15T10:00:00Z',
    };
    return HttpResponse.json(created, { status: 201 });
  }),
  http.post('/api/v1/schedules/:scheduleId/pause', ({ params }) =>
    HttpResponse.json({
      id: String(params.scheduleId),
      name: 'default-schedule',
      jobType: 'DATA_SYNC',
      priority: 'NORMAL',
      cronExpression: '0 */5 * * * *',
      timezone: 'UTC',
      misfirePolicy: 'FIRE_ONCE',
      maxRetries: 3,
      timeoutMs: 300000,
      isActive: false,
      lastRunAt: null,
      nextRunAt: '2026-12-15T12:00:00Z',
      payload: {},
      createdAt: '2026-12-15T10:00:00Z',
      updatedAt: '2026-12-15T10:05:00Z',
    } satisfies ScheduleResponse),
  ),
  http.post('/api/v1/schedules/:scheduleId/resume', ({ params }) =>
    HttpResponse.json({
      id: String(params.scheduleId),
      name: 'default-schedule',
      jobType: 'DATA_SYNC',
      priority: 'NORMAL',
      cronExpression: '0 */5 * * * *',
      timezone: 'UTC',
      misfirePolicy: 'FIRE_ONCE',
      maxRetries: 3,
      timeoutMs: 300000,
      isActive: true,
      lastRunAt: null,
      nextRunAt: '2026-12-15T12:05:00Z',
      payload: {},
      createdAt: '2026-12-15T10:00:00Z',
      updatedAt: '2026-12-15T10:06:00Z',
    } satisfies ScheduleResponse),
  ),
  http.delete('/api/v1/schedules/:scheduleId', () => new HttpResponse(null, { status: 204 })),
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
  http.get('/api/v1/dlq', () =>
    HttpResponse.json({
      entries: [],
      page: 0,
      size: 20,
      totalElements: 0,
      totalPages: 0,
      hasNext: false,
    }),
  ),
  http.get('/api/v1/admin/outbox', () =>
    HttpResponse.json({
      events: [],
      page: 0,
      size: 20,
      totalElements: 0,
      totalPages: 0,
      hasNext: false,
    }),
  ),
];

export const server = setupServer(...defaultHandlers);

