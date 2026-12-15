import { apiRequest } from './client';
import type { CreateScheduleRequest, ScheduleResponse, SpringPage } from './types';

export const scheduleKeys = {
  all: ['schedules'] as const,
  lists: () => [...scheduleKeys.all, 'list'] as const,
  list: (page = 0, size = 20) => [...scheduleKeys.lists(), { page, size }] as const,
  details: () => [...scheduleKeys.all, 'detail'] as const,
  detail: (scheduleId: string) => [...scheduleKeys.details(), scheduleId] as const,
};

export function fetchSchedules(page = 0, size = 20): Promise<SpringPage<ScheduleResponse>> {
  const search = new URLSearchParams();
  search.set('page', String(page));
  search.set('size', String(size));
  return apiRequest<SpringPage<ScheduleResponse>>(`/v1/schedules?${search.toString()}`);
}

export function createSchedule(payload: CreateScheduleRequest): Promise<ScheduleResponse> {
  return apiRequest<ScheduleResponse>('/v1/schedules', {
    method: 'POST',
    body: payload,
  });
}

export function pauseSchedule(scheduleId: string): Promise<ScheduleResponse> {
  return apiRequest<ScheduleResponse>(
    `/v1/schedules/${encodeURIComponent(scheduleId)}/pause`,
    {
      method: 'POST',
    },
  );
}

export function resumeSchedule(scheduleId: string): Promise<ScheduleResponse> {
  return apiRequest<ScheduleResponse>(
    `/v1/schedules/${encodeURIComponent(scheduleId)}/resume`,
    {
      method: 'POST',
    },
  );
}

export function deleteSchedule(scheduleId: string): Promise<void> {
  return apiRequest<void>(`/v1/schedules/${encodeURIComponent(scheduleId)}`, {
    method: 'DELETE',
  });
}
