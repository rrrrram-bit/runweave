import { apiBlobRequest, apiRequest } from './client';
import type {
  ArtifactResponse,
  CreateJobRequest,
  JobExecutionsPage,
  JobLogsPage,
  JobPriority,
  JobResponse,
  JobStatus,
  JobType,
  SpringPage,
} from './types';

export interface JobListFilters {
  page?: number;
  size?: number;
  status?: JobStatus | '' | 'ALL';
  priority?: JobPriority | '' | 'ALL';
  jobType?: JobType | '' | 'ALL';
}

export interface NormalizedJobListFilters {
  page: number;
  size: number;
  status?: JobStatus;
  priority?: JobPriority;
  jobType?: JobType;
}

function normalizeFilter<T extends string>(value: T | '' | 'ALL' | undefined): T | undefined {
  if (!value || value === 'ALL') {
    return undefined;
  }
  return value;
}

export function normalizeJobListFilters(filters: JobListFilters = {}): NormalizedJobListFilters {
  const normalized: NormalizedJobListFilters = {
    page: filters.page ?? 0,
    size: filters.size ?? 20,
  };
  const status = normalizeFilter(filters.status);
  const priority = normalizeFilter(filters.priority);
  const jobType = normalizeFilter(filters.jobType);
  if (status) {
    normalized.status = status;
  }
  if (priority) {
    normalized.priority = priority;
  }
  if (jobType) {
    normalized.jobType = jobType;
  }
  return normalized;
}

export const jobKeys = {
  all: ['jobs'] as const,
  lists: () => [...jobKeys.all, 'list'] as const,
  list: (filters: JobListFilters = {}) =>
    [...jobKeys.lists(), normalizeJobListFilters(filters)] as const,
  details: () => [...jobKeys.all, 'detail'] as const,
  detail: (jobId: string) => [...jobKeys.details(), jobId] as const,
  executions: (jobId: string, page = 0) =>
    [...jobKeys.detail(jobId), 'executions', page] as const,
  artifacts: (jobId: string) => [...jobKeys.detail(jobId), 'artifacts'] as const,
  logs: (executionId: string) => ['executions', executionId, 'logs'] as const,
};

export function fetchJobs(params: JobListFilters = {}): Promise<SpringPage<JobResponse>> {
  const normalized = normalizeJobListFilters(params);
  const search = new URLSearchParams();
  search.set('page', String(normalized.page));
  search.set('size', String(normalized.size));
  if (normalized.status) {
    search.set('status', normalized.status);
  }
  if (normalized.priority) {
    search.set('priority', normalized.priority);
  }
  if (normalized.jobType) {
    search.set('jobType', normalized.jobType);
  }
  return apiRequest<SpringPage<JobResponse>>(`/v1/jobs?${search.toString()}`);
}

export function createJob(
  payload: CreateJobRequest,
  idempotencyKey?: string,
): Promise<JobResponse> {
  const headers: Record<string, string> = {};
  if (idempotencyKey && idempotencyKey.trim().length > 0) {
    headers['Idempotency-Key'] = idempotencyKey.trim();
  }
  return apiRequest<JobResponse>('/v1/jobs', {
    method: 'POST',
    body: payload,
    headers,
  });
}

export function fetchJobDetail(jobId: string): Promise<JobResponse> {
  return apiRequest<JobResponse>(`/v1/jobs/${encodeURIComponent(jobId)}`);
}

export function cancelJob(jobId: string): Promise<JobResponse> {
  return apiRequest<JobResponse>(`/v1/jobs/${encodeURIComponent(jobId)}/cancel`, {
    method: 'POST',
  });
}

export function fetchJobExecutions(
  jobId: string,
  page = 0,
  size = 20,
): Promise<JobExecutionsPage> {
  const search = new URLSearchParams();
  search.set('page', String(page));
  search.set('size', String(size));
  return apiRequest<JobExecutionsPage>(
    `/v1/jobs/${encodeURIComponent(jobId)}/executions?${search.toString()}`,
  );
}

export function fetchExecutionLogs(
  executionId: string,
  afterId = 0,
  limit = 100,
): Promise<JobLogsPage> {
  const search = new URLSearchParams();
  search.set('afterId', String(afterId));
  search.set('limit', String(limit));
  return apiRequest<JobLogsPage>(
    `/v1/executions/${encodeURIComponent(executionId)}/logs?${search.toString()}`,
  );
}

export function fetchJobArtifacts(jobId: string): Promise<ArtifactResponse[]> {
  return apiRequest<ArtifactResponse[]>(`/v1/jobs/${encodeURIComponent(jobId)}/artifacts`);
}

export function triggerBlobDownload(blob: Blob, filename: string): void {
  const objectUrl = URL.createObjectURL(blob);
  const anchor = document.createElement('a');
  anchor.href = objectUrl;
  anchor.download = filename;
  anchor.rel = 'noopener';
  anchor.style.display = 'none';
  document.body.appendChild(anchor);
  try {
    anchor.click();
  } finally {
    document.body.removeChild(anchor);
    URL.revokeObjectURL(objectUrl);
  }
}

export async function downloadJobArtifact(
  artifactId: string,
  fallbackFilename = 'artifact',
): Promise<{ filename: string }> {
  const { blob, filename } = await apiBlobRequest(
    `/v1/artifacts/${encodeURIComponent(artifactId)}/download`,
  );
  const resolvedFilename = filename || fallbackFilename;
  triggerBlobDownload(blob, resolvedFilename);
  return { filename: resolvedFilename };
}

