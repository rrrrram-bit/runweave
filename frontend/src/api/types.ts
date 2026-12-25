// Backend-verified TypeScript contracts matching RunWeave Java DTOs & Enums

export type Role = 'USER' | 'ADMIN' | 'DEMO';

export type JobType = 'HTTP_WEBHOOK' | 'DATA_SYNC' | 'REPORT_GENERATION';

export type JobPriority = 'CRITICAL' | 'HIGH' | 'NORMAL' | 'LOW';

export type JobStatus =
  | 'PENDING'
  | 'QUEUED'
  | 'RUNNING'
  | 'RETRY_SCHEDULED'
  | 'COMPLETED'
  | 'DEAD_LETTER'
  | 'CANCELLED';

export type ScheduleType = 'IMMEDIATE' | 'DELAYED' | 'RECURRING';

export type ExecutionStatus =
  | 'RUNNING'
  | 'SUCCEEDED'
  | 'COMPLETED'
  | 'FAILED'
  | 'TIMED_OUT'
  | 'CANCELLED';

export type LogLevel = 'DEBUG' | 'INFO' | 'WARN' | 'ERROR';

export type MisfirePolicy = 'SKIP' | 'FIRE_ONCE' | 'CATCH_UP';

export type WorkerStatus = 'ACTIVE' | 'DRAINING' | 'OFFLINE';

export type OutboxStatus = 'PENDING' | 'PROCESSING' | 'PUBLISHED' | 'FAILED';

export type ArtifactStatus = 'STAGED' | 'READY' | 'DELETING';

export interface ArtifactResponse {
  id: string;
  filename: string;
  contentType: string;
  format: string;
  fileSize: number;
  sha256Checksum: string;
  status: ArtifactStatus;
  createdAt: string;
}

// Auth DTOs (AuthDtos.java)
export interface RegisterRequest {
  email: string;
  password: string;
  fullName: string;
}

export interface LoginRequest {
  email: string;
  password: string;
}

export interface RefreshRequest {
  refreshToken: string;
}

export interface UserProfileResponse {
  id: string;
  email: string;
  fullName: string;
  role: Role;
  createdAt: string;
}

export interface AuthResponse {
  accessToken: string;
  refreshToken: string;
  tokenType: string;
  expiresInSeconds: number;
  user: UserProfileResponse;
}

// Spring Data Page<T> (used by GET /v1/jobs and GET /v1/schedules)
export interface SpringPage<T> {
  content: T[];
  number: number;
  size: number;
  totalElements: number;
  totalPages: number;
  first: boolean;
  last: boolean;
  empty: boolean;
}

// Job DTOs (JobDtos.java)
export interface CreateJobRequest {
  name: string;
  jobType: JobType;
  priority?: JobPriority;
  scheduleType?: ScheduleType;
  scheduledAt?: string;
  maxRetries?: number;
  initialBackoffMs?: number;
  backoffMultiplier?: number;
  timeoutMs?: number;
  payload?: Record<string, unknown>;
}

export interface JobResponse {
  id: string;
  scheduleId: string | null;
  name: string;
  jobType: JobType;
  priority: JobPriority;
  status: JobStatus;
  scheduleType: ScheduleType;
  scheduledAt: string | null;
  nextRunAt: string | null;
  maxRetries: number;
  retryCount: number;
  timeoutMs: number;
  idempotencyKey: string | null;
  payload: Record<string, unknown> | null;
  createdAt: string;
  updatedAt: string;
}

export interface AdminJobResponse {
  id: string;
  createdBy: string;
  scheduleId: string | null;
  name: string;
  jobType: JobType;
  priority: JobPriority;
  status: JobStatus;
  scheduleType: ScheduleType;
  maxRetries: number;
  retryCount: number;
  activeExecutionId: string | null;
  leaseOwner: string | null;
  leaseEpoch: number;
  leaseExpiresAt: string | null;
  createdAt: string;
  updatedAt: string;
}

export interface JobExecutionResponse {
  id: string;
  jobId: string;
  workerId: string;
  attemptNumber: number;
  status: ExecutionStatus;
  startedAt: string;
  finishedAt: string | null;
  durationMs: number | null;
  errorMessage: string | null;
  resultSummary: Record<string, unknown> | null;
}

export interface JobExecutionsPage {
  executions: JobExecutionResponse[];
  page: number;
  size: number;
  totalElements: number;
  totalPages: number;
  hasNext: boolean;
}

export interface JobLogEntry {
  id: number;
  level: LogLevel;
  message: string;
  metadata: Record<string, unknown> | null;
  loggedAt: string;
}

export interface JobLogsPage {
  executionId: string;
  logs: JobLogEntry[];
  nextCursor: number | null;
}

// Schedule DTOs (ScheduleDtos.java)
export interface CreateScheduleRequest {
  name: string;
  jobType: JobType;
  priority?: JobPriority;
  cronExpression: string;
  timezone?: string;
  misfirePolicy?: MisfirePolicy;
  maxRetries?: number;
  initialBackoffMs?: number;
  backoffMultiplier?: number;
  timeoutMs?: number;
  payload?: Record<string, unknown>;
}

export interface ScheduleResponse {
  id: string;
  name: string;
  jobType: JobType;
  priority: JobPriority;
  cronExpression: string;
  timezone: string;
  misfirePolicy: MisfirePolicy;
  maxRetries: number;
  timeoutMs: number;
  isActive: boolean;
  lastRunAt: string | null;
  nextRunAt: string | null;
  payload: Record<string, unknown> | null;
  createdAt: string;
  updatedAt: string;
}

// Dashboard DTOs (DashboardDtos.java)
export interface UserDashboardSummary {
  totalJobs: number;
  jobCountsByStatus: Record<JobStatus, number>;
  activeSchedules: number;
  totalSchedules: number;
}

export interface WorkerFleetSummary {
  activeWorkers: number;
  drainingWorkers: number;
  offlineWorkers: number;
  activeWorkerCapacity: number;
  activeWorkerJobs: number;
  availableCapacity: number;
  drainingWorkerJobs: number;
  offlineWorkerJobs: number;
}

export interface OutboxSummary {
  countsByStatus: Record<OutboxStatus, number>;
  oldestPendingAgeSeconds: number;
}

export interface AdminDashboardSummary {
  totalJobs: number;
  jobCountsByStatus: Record<JobStatus, number>;
  activeSchedules: number;
  workers: WorkerFleetSummary;
  outbox: OutboxSummary;
  unresolvedDlqCount: number;
}

// Worker DTOs (WorkerDtos.java)
export interface WorkerResponse {
  id: string;
  hostname: string;
  status: WorkerStatus;
  version: string;
  registeredAt: string;
  lastHeartbeatAt: string;
  maxConcurrency: number;
  activeJobs: number;
  availableCapacity: number;
  heartbeatAgeSeconds: number;
  heartbeatHealthy: boolean;
}

export interface WorkersPage {
  workers: WorkerResponse[];
  page: number;
  size: number;
  totalElements: number;
  totalPages: number;
  hasNext: boolean;
}

// DLQ DTOs (DlqDtos.java)
export interface DlqEntryResponse {
  id: string;
  jobId: string;
  lastExecutionId: string | null;
  jobSnapshot: Record<string, unknown>;
  failureReason: string;
  totalAttempts: number;
  failedAt: string;
  reprocessedAt: string | null;
  reprocessedBy: string | null;
}

export interface DlqPage {
  entries: DlqEntryResponse[];
  page: number;
  size: number;
  totalElements: number;
  totalPages: number;
  hasNext: boolean;
}

export interface DlqReplayResponse {
  dlqId: string;
  jobId: string;
  status: JobStatus;
  reprocessedAt: string;
  reprocessedBy: string;
}

// Outbox Admin DTOs (OutboxAdminDtos.java)
export interface OutboxEventResponse {
  id: string;
  aggregateType: string;
  aggregateId: string;
  eventType: string;
  payload: Record<string, unknown>;
  status: OutboxStatus;
  retryCount: number;
  maxRetries: number;
  nextAttemptAt: string;
  lastError: string | null;
  lockedBy: string | null;
  lockedUntil: string | null;
  createdAt: string;
  publishedAt: string | null;
}

export interface OutboxPage {
  events: OutboxEventResponse[];
  page: number;
  size: number;
  totalElements: number;
  totalPages: number;
  hasNext: boolean;
}

export interface OutboxRetryResponse {
  id: string;
  status: OutboxStatus;
  retryCount: number;
  nextAttemptAt: string;
}

// RFC 7807 ProblemDetail (GlobalExceptionHandler.java)
export interface ProblemDetailPayload {
  type?: string;
  title?: string;
  status?: number;
  detail?: string;
  instance?: string;
  timestamp?: string;
  errors?: Record<string, string>;
}

// Actuator Public Health Summary (/actuator/health)
export interface ActuatorHealthSummary {
  status: 'UP' | 'DOWN' | 'OUT_OF_SERVICE' | 'UNKNOWN';
}

