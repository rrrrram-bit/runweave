import React, { useId, useRef, useState } from 'react';
import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query';
import { Cpu, ExternalLink, Info, Play, RefreshCw } from 'lucide-react';
import { Link } from 'react-router-dom';
import { adminKeys, fetchWorkers } from '../api/admin';
import { ApiProblemError } from '../api/client';
import {
  createJob,
  fetchExecutionLogs,
  fetchJobExecutions,
  fetchJobs,
  jobKeys,
} from '../api/jobs';
import type { CreateJobRequest, JobPriority, JobResponse } from '../api/types';
import { useAuth } from '../auth/AuthContext';
import {
  Button,
  Card,
  EmptyState,
  ErrorBanner,
  FormField,
  JsonPayloadEditor,
  LoadingSpinner,
  StatusBadge,
  useToast,
} from '../components/ui';

import { ReportFormatField } from '../components/jobs/ReportFormatField';
import {
  REPORT_GENERATION_DEFAULT_PAYLOAD,
  type SupportedReportFormat,
  validateReportGenerationPayload,
  withReportFormat,
} from '../components/jobs/reportPayload';

type PlaygroundJobType = 'DATA_SYNC' | 'REPORT_GENERATION';

const PAYLOAD_TEMPLATES: Record<PlaygroundJobType, Record<string, unknown>> = {
  DATA_SYNC: {
    source: 'orders-db',
    destination: 'analytics-warehouse',
    recordCount: 100,
    batchSize: 50,
  },
  REPORT_GENERATION: REPORT_GENERATION_DEFAULT_PAYLOAD,
};

export function AppPlaygroundPage() {
  const { user } = useAuth();
  const isAdmin = user?.role === 'ADMIN';
  const isDemo = user?.role === 'DEMO';
  const queryClient = useQueryClient();
  const { pushToast } = useToast();

  const jobTypeId = useId();
  const priorityId = useId();
  const payloadId = useId();

  const [name, setName] = useState('playground-sync-job');
  const [jobType, setJobType] = useState<PlaygroundJobType>('DATA_SYNC');
  const [priority, setPriority] = useState<JobPriority>('HIGH');
  const [maxRetries, setMaxRetries] = useState(isDemo ? '2' : '3');
  const [timeoutMs, setTimeoutMs] = useState(isDemo ? '60000' : '300000');
  const [payload, setPayload] = useState<Record<string, unknown>>(
    () => PAYLOAD_TEMPLATES.DATA_SYNC,
  );
  const [payloadDirty, setPayloadDirty] = useState(false);
  const [payloadValidationError, setPayloadValidationError] = useState<string | null>(null);
  const [payloadSyncKey, setPayloadSyncKey] = useState(0);
  const [showPayloadValidation, setShowPayloadValidation] = useState(false);
  const [fieldErrors, setFieldErrors] = useState<Record<string, string>>({});
  const [submitError, setSubmitError] = useState<unknown>(null);
  const [selectedJobId, setSelectedJobId] = useState<string | null>(null);
  const [autoRefresh, setAutoRefresh] = useState(false);

  const idempotencyRef = useRef<{ key: string; fingerprint: string } | null>(null);

  const jobsQuery = useQuery({
    queryKey: jobKeys.list({ page: 0, size: 20 }),
    queryFn: () => fetchJobs({ page: 0, size: 20 }),
    refetchInterval: autoRefresh ? 5000 : false,
  });

  const workersQuery = useQuery({
    queryKey: adminKeys.workers(0, 20),
    queryFn: () => fetchWorkers(0, 20),
    enabled: isAdmin,
    refetchInterval: autoRefresh ? 5000 : false,
  });

  const activeJobId = selectedJobId ?? jobsQuery.data?.content[0]?.id ?? null;

  const executionsQuery = useQuery({
    queryKey: jobKeys.executions(activeJobId ?? '', 0),
    queryFn: () => fetchJobExecutions(activeJobId ?? '', 0, 10),
    enabled: Boolean(activeJobId),
    refetchInterval: autoRefresh ? 5000 : false,
  });

  const latestExecution = executionsQuery.data?.executions[0] ?? null;

  const logsQuery = useQuery({
    queryKey: jobKeys.logs(latestExecution?.id ?? ''),
    queryFn: () => fetchExecutionLogs(latestExecution?.id ?? '', 0, 50),
    enabled: Boolean(latestExecution?.id),
    refetchInterval: autoRefresh ? 5000 : false,
  });

  const submitMutation = useMutation({
    mutationFn: ({
      request,
      idempotencyKey,
    }: {
      request: CreateJobRequest;
      idempotencyKey: string;
    }) => createJob(request, idempotencyKey),
    onSuccess: (created) => {
      setSelectedJobId(created.id);
      idempotencyRef.current = null;
      void queryClient.invalidateQueries({ queryKey: jobKeys.lists() });
      void queryClient.invalidateQueries({ queryKey: ['dashboard'] });
      pushToast({
        tone: 'success',
        title: 'Job submitted to backend',
        description: `${created.name} (${created.status}) created.`,
      });
    },
    onError: (err) => {
      setSubmitError(err);
      if (err instanceof ApiProblemError && err.validationErrors) {
        setFieldErrors(err.validationErrors);
      }
    },
  });

  const handleJobTypeChange = (nextType: PlaygroundJobType) => {
    setJobType(nextType);
    if (!payloadDirty) {
      setPayload(PAYLOAD_TEMPLATES[nextType]);
      setPayloadValidationError(null);
      setPayloadSyncKey((k) => k + 1);
      setShowPayloadValidation(false);
    }
  };

  const handleResetTemplate = () => {
    setPayload(PAYLOAD_TEMPLATES[jobType]);
    setPayloadDirty(false);
    setPayloadValidationError(null);
    setPayloadSyncKey((k) => k + 1);
    setShowPayloadValidation(false);
    setFieldErrors((prev) => {
      if (!prev.payload) {
        return prev;
      }
      const next = { ...prev };
      delete next.payload;
      return next;
    });
  };

  const updateReportPayload = (nextPayload: Record<string, unknown>) => {
    setPayload(nextPayload);
    setPayloadDirty(true);
    setPayloadValidationError(null);
    setPayloadSyncKey((k) => k + 1);
    if (!validateReportGenerationPayload(nextPayload)) {
      setFieldErrors((prev) => {
        if (!prev.payload) {
          return prev;
        }
        const next = { ...prev };
        delete next.payload;
        return next;
      });
    }
  };

  const handleReportFormatChange = (nextFormat: SupportedReportFormat) => {
    updateReportPayload(withReportFormat(payload, nextFormat));
  };

  const handleSubmit = (event: React.FormEvent) => {
    event.preventDefault();
    setFieldErrors({});
    setSubmitError(null);

    const errors: Record<string, string> = {};
    const trimmedName = name.trim();
    if (!trimmedName) {
      errors.name = 'Job name is required';
    } else if (trimmedName.length > 200) {
      errors.name = 'Job name must not exceed 200 characters';
    }

    const parsedMaxRetries = Number(maxRetries);
    if (!Number.isInteger(parsedMaxRetries) || parsedMaxRetries < 0 || parsedMaxRetries > 20) {
      errors.maxRetries = 'Must be an integer between 0 and 20';
    }

    const parsedTimeout = Number(timeoutMs);
    if (!Number.isInteger(parsedTimeout) || parsedTimeout < 1000 || parsedTimeout > 3600000) {
      errors.timeoutMs = 'Must be an integer between 1000 and 3600000 ms';
    }

    if (payloadValidationError) {
      errors.payload = payloadValidationError;
      setShowPayloadValidation(true);
    } else if (jobType === 'REPORT_GENERATION') {
      const reportValidationError = validateReportGenerationPayload(payload);
      if (reportValidationError) {
        errors.payload = reportValidationError;
        setShowPayloadValidation(true);
      }
    }

    if (Object.keys(errors).length > 0) {
      setFieldErrors(errors);
      return;
    }

    const requestBody: CreateJobRequest = {
      name: trimmedName,
      jobType,
      priority,
      scheduleType: 'IMMEDIATE',
      maxRetries: parsedMaxRetries,
      timeoutMs: parsedTimeout,
      payload,
    };

    const fingerprint = JSON.stringify(requestBody);
    if (!idempotencyRef.current || idempotencyRef.current.fingerprint !== fingerprint) {
      idempotencyRef.current = {
        key: crypto.randomUUID(),
        fingerprint,
      };
    }

    submitMutation.mutate({
      request: requestBody,
      idempotencyKey: idempotencyRef.current.key,
    });
  };

  const jobs = jobsQuery.data?.content ?? [];
  const queuedJobs = jobs.filter(
    (j) => j.status === 'QUEUED' || j.status === 'PENDING' || j.status === 'RETRY_SCHEDULED',
  );
  const runningJobs = jobs.filter((j) => j.status === 'RUNNING');
  const terminalJobs = jobs.filter(
    (j) => j.status === 'COMPLETED' || j.status === 'DEAD_LETTER' || j.status === 'CANCELLED',
  );

  const renderJobItem = (job: JobResponse) => {
    const isSelected = job.id === activeJobId;
    return (
      <div
        key={job.id}
        className={`flex items-center justify-between gap-2 rounded-md border px-3 py-2 text-xs transition-colors ${
          isSelected
            ? 'border-sky-300 bg-sky-50/60'
            : 'border-border-subtle bg-canvas hover:bg-hover'
        }`}
      >
        <button
          type="button"
          onClick={() => setSelectedJobId(job.id)}
          className="min-w-0 flex-1 text-left cursor-pointer"
        >
          <p className="truncate font-medium text-text-primary">{job.name}</p>
          <p className="font-mono text-[11px] text-text-muted">
            {job.jobType} · {job.priority}
          </p>
        </button>
        <div className="flex shrink-0 items-center gap-2">
          <StatusBadge status={job.status} />
          <Link
            to={`/jobs/${job.id}`}
            aria-label={`View details for ${job.name}`}
            className="rounded p-1 text-text-secondary hover:bg-surface hover:text-text-primary"
          >
            <ExternalLink className="h-3.5 w-3.5" aria-hidden="true" />
          </Link>
        </div>
      </div>
    );
  };

  return (
    <div className="space-y-5">
      <div className="flex flex-wrap items-center justify-between gap-3">
        <div>
          <h1 className="text-xl font-semibold tracking-tight text-text-primary">
            Worker Playground
          </h1>
          <p className="mt-0.5 text-xs text-text-secondary">
            Submit real jobs to the backend Jobs API and inspect live execution attempts, worker
            assignments, and logs.
          </p>
        </div>
        <div className="flex flex-wrap items-center gap-2">
          <label className="inline-flex items-center gap-1.5 rounded-md border border-border-subtle bg-surface px-2.5 py-1.5 text-xs text-text-secondary cursor-pointer">
            <input
              type="checkbox"
              checked={autoRefresh}
              onChange={(e) => setAutoRefresh(e.target.checked)}
              className="rounded border-border-subtle"
            />
            Auto-refresh (5s)
          </label>
          <Button
            variant="secondary"
            size="sm"
            isLoading={jobsQuery.isFetching || workersQuery.isFetching}
            onClick={() => {
              void jobsQuery.refetch();
              if (isAdmin) {
                void workersQuery.refetch();
              }
              if (activeJobId) {
                void executionsQuery.refetch();
              }
            }}
          >
            <RefreshCw className="h-3.5 w-3.5" aria-hidden="true" />
            Refresh
          </Button>
        </div>
      </div>

      <div className="grid grid-cols-1 gap-5 lg:grid-cols-12">
        {/* A. Submit Work */}
        <div className="lg:col-span-5">
          <Card
            title="Submit Work"
            description="Dispatches directly via POST /api/v1/jobs"
          >
            <form onSubmit={handleSubmit} className="space-y-3" noValidate>
              {submitError !== null && <ErrorBanner error={submitError} />}

              <FormField
                label="Job Name"
                name="name"
                required
                maxLength={200}
                value={name}
                onChange={(e) => setName(e.target.value)}
                error={fieldErrors.name}
              />

              <div className="grid grid-cols-1 gap-3 sm:grid-cols-2">
                <div className="space-y-1.5">
                  <label
                    htmlFor={jobTypeId}
                    className="block text-xs font-medium text-text-secondary"
                  >
                    Job Type
                  </label>
                  <select
                    id={jobTypeId}
                    value={jobType}
                    onChange={(e) => handleJobTypeChange(e.target.value as PlaygroundJobType)}
                    className="h-9 w-full rounded border border-border-subtle bg-canvas px-2.5 font-mono text-xs text-text-primary"
                  >
                    <option value="DATA_SYNC">DATA_SYNC</option>
                    <option value="REPORT_GENERATION">REPORT_GENERATION</option>
                  </select>
                </div>

                <div className="space-y-1.5">
                  <label
                    htmlFor={priorityId}
                    className="block text-xs font-medium text-text-secondary"
                  >
                    Priority
                  </label>
                  <select
                    id={priorityId}
                    value={priority}
                    onChange={(e) => setPriority(e.target.value as JobPriority)}
                    className="h-9 w-full rounded border border-border-subtle bg-canvas px-2.5 font-mono text-xs text-text-primary"
                  >
                    <option value="CRITICAL">CRITICAL</option>
                    <option value="HIGH">HIGH</option>
                    <option value="NORMAL">NORMAL</option>
                    <option value="LOW">LOW</option>
                  </select>
                </div>
              </div>

              <div className="grid grid-cols-2 gap-3">
                <FormField
                  label="Max Retries"
                  name="maxRetries"
                  type="number"
                  min={0}
                  max={20}
                  value={maxRetries}
                  onChange={(e) => setMaxRetries(e.target.value)}
                  error={fieldErrors.maxRetries}
                />
                <FormField
                  label="Timeout (ms)"
                  name="timeoutMs"
                  type="number"
                  min={1000}
                  max={3600000}
                  value={timeoutMs}
                  onChange={(e) => setTimeoutMs(e.target.value)}
                  error={fieldErrors.timeoutMs}
                />
              </div>

              {jobType === 'REPORT_GENERATION' && (
                <ReportFormatField
                  formatValue={payload.format}
                  onChange={handleReportFormatChange}
                  payload={payload}
                  onPayloadChange={updateReportPayload}
                  disabled={submitMutation.isPending}
                />
              )}

              <JsonPayloadEditor
                id={payloadId}
                value={payload}
                syncKey={payloadSyncKey}
                onChange={(nextValue, validationError) => {
                  setPayload(nextValue);
                  setPayloadDirty(true);
                  setPayloadValidationError(validationError);
                  if (!validationError) {
                    setFieldErrors((prev) => {
                      if (!prev.payload) {
                        return prev;
                      }
                      const next = { ...prev };
                      delete next.payload;
                      return next;
                    });
                  }
                }}
                onResetTemplate={handleResetTemplate}
                error={fieldErrors.payload}
                showValidationErrors={showPayloadValidation}
                disabled={submitMutation.isPending}
              />

              <Button
                type="submit"
                variant="primary"
                className="w-full"
                isLoading={submitMutation.isPending}
              >
                <Play className="h-3.5 w-3.5" aria-hidden="true" />
                Submit Job
              </Button>
            </form>
          </Card>
        </div>

        {/* B. Observe Execution */}
        <div className="space-y-5 lg:col-span-7">
          <Card
            title="Live Job Execution Feed"
            description="Actual jobs from GET /api/v1/jobs — click any job to inspect worker & logs"
          >
            {jobsQuery.isLoading && <LoadingSpinner label="Loading jobs..." />}
            {jobsQuery.isError && (
              <ErrorBanner
                error={jobsQuery.error}
                onRetry={() => {
                  void jobsQuery.refetch();
                }}
              />
            )}
            {!jobsQuery.isLoading && !jobsQuery.isError && jobs.length === 0 && (
              <EmptyState
                title="No jobs in queue"
                description="Submit a DATA_SYNC or REPORT_GENERATION job on the left to observe execution."
              />
            )}
            {!jobsQuery.isLoading && !jobsQuery.isError && jobs.length > 0 && (
              <div className="grid grid-cols-1 gap-4 sm:grid-cols-3">
                <div className="space-y-2">
                  <p className="font-mono text-[11px] font-semibold uppercase text-text-muted">
                    Queued ({queuedJobs.length})
                  </p>
                  <div className="space-y-2">
                    {queuedJobs.slice(0, 4).map(renderJobItem)}
                    {queuedJobs.length === 0 && (
                      <p className="text-xs text-text-muted">None queued</p>
                    )}
                  </div>
                </div>
                <div className="space-y-2">
                  <p className="font-mono text-[11px] font-semibold uppercase text-text-muted">
                    Running ({runningJobs.length})
                  </p>
                  <div className="space-y-2">
                    {runningJobs.slice(0, 4).map(renderJobItem)}
                    {runningJobs.length === 0 && (
                      <p className="text-xs text-text-muted">None running</p>
                    )}
                  </div>
                </div>
                <div className="space-y-2">
                  <p className="font-mono text-[11px] font-semibold uppercase text-text-muted">
                    Completed / Failed ({terminalJobs.length})
                  </p>
                  <div className="space-y-2">
                    {terminalJobs.slice(0, 4).map(renderJobItem)}
                    {terminalJobs.length === 0 && (
                      <p className="text-xs text-text-muted">None finished</p>
                    )}
                  </div>
                </div>
              </div>
            )}
          </Card>

          <Card
            title="Execution & Log Inspector"
            description={
              activeJobId
                ? `Execution attempts and logs for job ${activeJobId}`
                : 'Select a job above to inspect worker assignment, duration, and logs'
            }
            headerAction={
              activeJobId ? (
                <Link
                  to={`/jobs/${activeJobId}`}
                  className="text-xs font-medium text-accent-primary hover:underline"
                >
                  Open Job Detail →
                </Link>
              ) : undefined
            }
          >
            {!activeJobId && (
              <p className="text-xs text-text-muted">No job selected.</p>
            )}
            {activeJobId && executionsQuery.isLoading && (
              <LoadingSpinner label="Loading execution attempts..." />
            )}
            {activeJobId && executionsQuery.isError && (
              <ErrorBanner error={executionsQuery.error} />
            )}
            {activeJobId &&
              !executionsQuery.isLoading &&
              !executionsQuery.isError &&
              executionsQuery.data && (
                <div className="space-y-3">
                  {executionsQuery.data.executions.length === 0 ? (
                    <p className="text-xs text-text-secondary">
                      No execution attempts recorded yet for this job.
                    </p>
                  ) : (
                    <>
                      <div className="space-y-2">
                        {executionsQuery.data.executions.map((ex) => (
                          <div
                            key={ex.id}
                            className="flex flex-wrap items-center justify-between gap-2 rounded-md border border-border-subtle bg-canvas px-3 py-2 text-xs"
                          >
                            <div>
                              <span className="font-mono font-medium text-text-primary">
                                Attempt #{ex.attemptNumber}
                              </span>{' '}
                              <span className="font-mono text-text-secondary">
                                · Worker: {ex.workerId}
                              </span>
                            </div>
                            <div className="flex items-center gap-3">
                              <span className="font-mono text-text-muted tabular-nums">
                                {ex.durationMs !== null ? `${ex.durationMs} ms` : 'In progress'}
                              </span>
                              <StatusBadge status={ex.status} />
                              <Link
                                to={`/executions/${ex.id}/logs`}
                                state={{ jobId: activeJobId }}
                                className="font-medium text-accent-primary hover:underline"
                              >
                                Full Logs
                              </Link>
                            </div>
                          </div>
                        ))}
                      </div>

                      {latestExecution && (
                        <div className="rounded-md border border-border-subtle bg-canvas p-3">
                          <p className="mb-2 font-mono text-[11px] font-semibold text-text-secondary">
                            Latest Execution Logs ({latestExecution.id})
                          </p>
                          {logsQuery.isLoading && <LoadingSpinner label="Loading logs..." />}
                          {logsQuery.isError && <ErrorBanner error={logsQuery.error} />}
                          {logsQuery.data && logsQuery.data.logs.length === 0 && (
                            <p className="text-xs text-text-muted">No log lines emitted yet.</p>
                          )}
                          {logsQuery.data && logsQuery.data.logs.length > 0 && (
                            <div className="max-h-40 space-y-1 overflow-y-auto font-mono text-[11px]">
                              {logsQuery.data.logs.map((entry) => (
                                <div key={entry.id} className="text-text-primary">
                                  <span className="text-text-muted">[{entry.level}]</span>{' '}
                                  {entry.message}
                                </div>
                              ))}
                            </div>
                          )}
                        </div>
                      )}
                    </>
                  )}
                </div>
              )}
          </Card>
        </div>
      </div>

      {/* C. Worker Monitoring */}
      <Card
        title="Worker Fleet Monitoring"
        description="Real worker status, capacity, and heartbeats"
        headerAction={
          isAdmin ? (
            <Link
              to="/admin/workers"
              className="text-xs font-medium text-accent-primary hover:underline"
            >
              Open Workers Console →
            </Link>
          ) : undefined
        }
      >
        {!isAdmin ? (
          <div className="flex items-start gap-2.5 rounded-md border border-border-subtle bg-canvas p-3.5 text-xs text-text-secondary">
            <Info className="mt-0.5 h-4 w-4 shrink-0 text-sky-600" aria-hidden="true" />
            <div>
              <p className="font-medium text-text-primary">
                Cluster-wide worker fleet listing requires ADMIN role
              </p>
              <p className="mt-0.5">
                The backend endpoint <code className="font-mono">GET /api/v1/workers</code> is
                restricted to <code className="font-mono">ADMIN</code> operators. Individual job
                worker assignments (<code className="font-mono">workerId</code>) remain visible in
                the Execution &amp; Log Inspector above.
              </p>
            </div>
          </div>
        ) : (
          <>
            {workersQuery.isLoading && <LoadingSpinner label="Loading workers..." />}
            {workersQuery.isError && (
              <ErrorBanner
                error={workersQuery.error}
                onRetry={() => {
                  void workersQuery.refetch();
                }}
              />
            )}
            {workersQuery.data && workersQuery.data.workers.length === 0 && (
              <EmptyState
                title="No registered workers"
                description="Start a RunWeave worker process to see live heartbeats and capacity."
              />
            )}
            {workersQuery.data && workersQuery.data.workers.length > 0 && (
              <div className="space-y-3">
                <div className="grid grid-cols-1 gap-3 md:grid-cols-3">
                  {workersQuery.data.workers.map((w) => (
                    <div
                      key={w.id}
                      className="rounded-md border border-border-subtle bg-canvas p-3.5 text-xs"
                    >
                      <div className="flex items-center justify-between gap-2">
                        <div className="flex items-center gap-1.5 font-mono font-semibold text-text-primary">
                          <Cpu className="h-3.5 w-3.5 text-sky-600" aria-hidden="true" />
                          <span>{w.id}</span>
                        </div>
                        <StatusBadge status={w.status} />
                      </div>
                      <p className="mt-1 font-mono text-[11px] text-text-muted">{w.hostname}</p>
                      <dl className="mt-3 grid grid-cols-2 gap-2 border-t border-border-subtle pt-2.5">
                        <div>
                          <dt className="text-text-muted">Capacity</dt>
                          <dd className="font-mono font-medium text-text-primary tabular-nums">
                            {w.activeJobs} / {w.maxConcurrency}
                          </dd>
                        </div>
                        <div>
                          <dt className="text-text-muted">Last Heartbeat</dt>
                          <dd className="font-mono font-medium text-text-primary tabular-nums">
                            {w.heartbeatAgeSeconds}s ago
                          </dd>
                        </div>
                      </dl>
                    </div>
                  ))}
                </div>
                <p className="text-[11px] text-text-muted">
                  Note: <code className="font-mono">WorkerResponse</code> exposes capacity and
                  heartbeat health; per-worker current execution IDs are not exposed on this
                  endpoint and are instead tracked per-job in execution attempts.
                </p>
              </div>
            )}
          </>
        )}
      </Card>
    </div>
  );
}
