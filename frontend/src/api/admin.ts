import { apiRequest } from './client';
import type {
  DlqPage,
  DlqReplayResponse,
  OutboxPage,
  OutboxRetryResponse,
  OutboxStatus,
  WorkersPage,
} from './types';

export const adminKeys = {
  workers: (page = 0, size = 20) => ['admin', 'workers', { page, size }] as const,
  dlq: (unresolvedOnly = true, page = 0, size = 20) =>
    ['admin', 'dlq', { unresolvedOnly, page, size }] as const,
  outbox: (status: OutboxStatus | 'ALL' = 'ALL', page = 0, size = 20) =>
    ['admin', 'outbox', { status, page, size }] as const,
};

export function fetchWorkers(page = 0, size = 20): Promise<WorkersPage> {
  const search = new URLSearchParams();
  search.set('page', String(page));
  search.set('size', String(size));
  return apiRequest<WorkersPage>(`/v1/workers?${search.toString()}`);
}

export function fetchDlqEntries(
  unresolvedOnly = true,
  page = 0,
  size = 20,
): Promise<DlqPage> {
  const search = new URLSearchParams();
  search.set('unresolvedOnly', String(unresolvedOnly));
  search.set('page', String(page));
  search.set('size', String(size));
  return apiRequest<DlqPage>(`/v1/dlq?${search.toString()}`);
}

export function replayDlqEntry(dlqId: string): Promise<DlqReplayResponse> {
  return apiRequest<DlqReplayResponse>(`/v1/dlq/${encodeURIComponent(dlqId)}/replay`, {
    method: 'POST',
  });
}

export function fetchOutboxEvents(
  status: OutboxStatus | 'ALL' = 'ALL',
  page = 0,
  size = 20,
): Promise<OutboxPage> {
  const search = new URLSearchParams();
  search.set('page', String(page));
  search.set('size', String(size));
  if (status !== 'ALL') {
    search.set('status', status);
  }
  return apiRequest<OutboxPage>(`/v1/admin/outbox?${search.toString()}`);
}

export function retryOutboxEvent(eventId: string): Promise<OutboxRetryResponse> {
  return apiRequest<OutboxRetryResponse>(
    `/v1/admin/outbox/${encodeURIComponent(eventId)}/retry`,
    {
      method: 'POST',
    },
  );
}
