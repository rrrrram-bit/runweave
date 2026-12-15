import { apiRequest, resolveActuatorUrl } from './client';
import type {
  ActuatorHealthSummary,
  AdminDashboardSummary,
  UserDashboardSummary,
} from './types';

export function fetchUserDashboardSummary(): Promise<UserDashboardSummary> {
  return apiRequest<UserDashboardSummary>('/v1/dashboard/summary');
}

export function fetchAdminDashboardSummary(): Promise<AdminDashboardSummary> {
  return apiRequest<AdminDashboardSummary>('/v1/admin/dashboard/summary');
}

export async function fetchPublicHealth(signal?: AbortSignal): Promise<ActuatorHealthSummary> {
  const response = await fetch(resolveActuatorUrl('/actuator/health'), {
    method: 'GET',
    headers: { Accept: 'application/json' },
    signal,
  });
  if (!response.ok) {
    return { status: 'DOWN' };
  }
  const data = (await response.json()) as Partial<ActuatorHealthSummary>;
  return { status: data.status ?? 'UNKNOWN' };
}

