import { useState } from 'react';
import { useQuery } from '@tanstack/react-query';
import { ArrowLeft, Copy, RefreshCw } from 'lucide-react';
import { Link, useParams } from 'react-router-dom';
import { fetchJobDetail, fetchJobExecutions, jobKeys } from '../../api/jobs';
import type { JobExecutionResponse } from '../../api/types';
import { CancelJobModal, isJobCancellable } from '../../components/jobs/CancelJobModal';
import {
  Button,
  Card,
  DataTable,
  EmptyState,
  ErrorBanner,
  LoadingSpinner,
  Pagination,
  StatusBadge,
  useToast,
  type DataTableColumn,
} from '../../components/ui';

const EXECUTIONS_PAGE_SIZE = 20;

export function JobDetailPage() {
  const { jobId = '' } = useParams<{ jobId: string }>();
  const { pushToast } = useToast();
  const [executionsPage, setExecutionsPage] = useState(0);
  const [cancelOpen, setCancelOpen] = useState(false);

  const detailQuery = useQuery({
    queryKey: jobKeys.detail(jobId),
    queryFn: () => fetchJobDetail(jobId),
    enabled: Boolean(jobId),
  });

  const executionsQuery = useQuery({
    queryKey: jobKeys.executions(jobId, executionsPage),
    queryFn: () => fetchJobExecutions(jobId, executionsPage, EXECUTIONS_PAGE_SIZE),
    enabled: Boolean(jobId),
  });

  const copyText = async (text: string, label: string) => {
    try {
      await navigator.clipboard.writeText(text);
      pushToast({ tone: 'info', title: `${label} copied` });
    } catch {
      pushToast({ tone: 'warning', title: `Unable to copy ${label}` });
    }
  };

  const executionColumns: DataTableColumn<JobExecutionResponse>[] = [
    {
      key: 'id',
      header: 'Execution ID',
      mono: true,
      render: (ex) => (
        <Link
          to={`/executions/${ex.id}/logs`}
          state={{ jobId, jobName: detailQuery.data?.name }}
          className="text-accent-primary hover:underline"
        >
          {ex.id}
        </Link>
      ),
    },
    {
      key: 'attemptNumber',
      header: 'Attempt',
      align: 'right',
      mono: true,
      tabular: true,
      render: (ex) => `#${ex.attemptNumber}`,
    },
    {
      key: 'workerId',
      header: 'Worker ID',
      mono: true,
      render: (ex) => ex.workerId,
    },
    {
      key: 'status',
      header: 'Status',
      render: (ex) => <StatusBadge status={ex.status} />,
    },
    {
      key: 'startedAt',
      header: 'Started',
      mono: true,
      tabular: true,
      render: (ex) => new Date(ex.startedAt).toLocaleString(),
    },
    {
      key: 'finishedAt',
      header: 'Finished',
      mono: true,
      tabular: true,
      render: (ex) => (ex.finishedAt ? new Date(ex.finishedAt).toLocaleString() : '—'),
    },
    {
      key: 'durationMs',
      header: 'Duration',
      align: 'right',
      mono: true,
      tabular: true,
      render: (ex) => (ex.durationMs !== null ? `${ex.durationMs} ms` : '—'),
    },
    {
      key: 'errorMessage',
      header: 'Error Summary',
      render: (ex) => (
        <span className="block max-w-xs truncate text-xs text-text-secondary">
          {ex.errorMessage ?? '—'}
        </span>
      ),
    },
  ];

  const job = detailQuery.data;

  return (
    <div className="space-y-4">
      <div className="flex flex-wrap items-center justify-between gap-3">
        <div className="space-y-1">
          <Link
            to="/jobs"
            className="inline-flex items-center gap-1.5 text-xs text-text-secondary hover:text-text-primary"
          >
            <ArrowLeft className="h-3.5 w-3.5" aria-hidden="true" />
            Back to Jobs
          </Link>
          <div className="flex flex-wrap items-center gap-2.5">
            <h1 className="text-lg font-semibold tracking-tight text-text-primary">
              {job ? job.name : 'Job Detail'}
            </h1>
            {job && <StatusBadge status={job.status} />}
          </div>
        </div>

        {job && (
          <div className="flex items-center gap-2">
            <Button
              variant="secondary"
              size="sm"
              onClick={() => {
                void copyText(job.id, 'Job ID');
              }}
            >
              <Copy className="h-3.5 w-3.5" aria-hidden="true" />
              Copy ID
            </Button>
            <Button
              variant="secondary"
              size="sm"
              isLoading={detailQuery.isFetching && !detailQuery.isLoading}
              onClick={() => {
                void detailQuery.refetch();
                void executionsQuery.refetch();
              }}
            >
              <RefreshCw className="h-3.5 w-3.5" aria-hidden="true" />
              Refresh
            </Button>
            {isJobCancellable(job.status) && (
              <Button variant="danger" size="sm" onClick={() => setCancelOpen(true)}>
                Cancel Job
              </Button>
            )}
          </div>
        )}
      </div>

      {detailQuery.isLoading && (
        <div className="flex items-center justify-center rounded-md border border-border-subtle bg-surface py-12">
          <LoadingSpinner label="Loading job details..." />
        </div>
      )}

      {detailQuery.isError && (
        <ErrorBanner
          error={detailQuery.error}
          onRetry={() => {
            void detailQuery.refetch();
          }}
        />
      )}

      {job && (
        <>
          {/* Metadata */}
          <Card title="Job Metadata" description={`ID: ${job.id}`}>
            <dl className="grid grid-cols-1 gap-3 text-xs sm:grid-cols-2 lg:grid-cols-4">
              <div className="rounded border border-border-subtle bg-canvas p-3">
                <dt className="text-text-muted">Job Type</dt>
                <dd className="mt-1 font-mono text-text-primary">{job.jobType}</dd>
              </div>
              <div className="rounded border border-border-subtle bg-canvas p-3">
                <dt className="text-text-muted">Priority</dt>
                <dd className="mt-1 font-mono text-text-primary">{job.priority}</dd>
              </div>
              <div className="rounded border border-border-subtle bg-canvas p-3">
                <dt className="text-text-muted">Schedule Type</dt>
                <dd className="mt-1 font-mono text-text-primary">{job.scheduleType}</dd>
              </div>
              <div className="rounded border border-border-subtle bg-canvas p-3">
                <dt className="text-text-muted">Retry Progress</dt>
                <dd className="mt-1 font-mono text-text-primary tabular-nums">
                  {job.retryCount} / {job.maxRetries}
                </dd>
              </div>
              <div className="rounded border border-border-subtle bg-canvas p-3">
                <dt className="text-text-muted">Timeout</dt>
                <dd className="mt-1 font-mono text-text-primary tabular-nums">
                  {job.timeoutMs} ms
                </dd>
              </div>
              <div className="rounded border border-border-subtle bg-canvas p-3">
                <dt className="text-text-muted">Created</dt>
                <dd className="mt-1 font-mono text-text-primary tabular-nums">
                  {new Date(job.createdAt).toLocaleString()}
                </dd>
              </div>
              <div className="rounded border border-border-subtle bg-canvas p-3">
                <dt className="text-text-muted">Updated</dt>
                <dd className="mt-1 font-mono text-text-primary tabular-nums">
                  {new Date(job.updatedAt).toLocaleString()}
                </dd>
              </div>
              {job.scheduledAt && (
                <div className="rounded border border-border-subtle bg-canvas p-3">
                  <dt className="text-text-muted">Scheduled At</dt>
                  <dd className="mt-1 font-mono text-text-primary tabular-nums">
                    {new Date(job.scheduledAt).toLocaleString()}
                  </dd>
                </div>
              )}
              {job.nextRunAt && (
                <div className="rounded border border-border-subtle bg-canvas p-3">
                  <dt className="text-text-muted">Next Run At</dt>
                  <dd className="mt-1 font-mono text-text-primary tabular-nums">
                    {new Date(job.nextRunAt).toLocaleString()}
                  </dd>
                </div>
              )}
              {job.idempotencyKey && (
                <div className="rounded border border-border-subtle bg-canvas p-3">
                  <dt className="text-text-muted">Idempotency Key</dt>
                  <dd className="mt-1 truncate font-mono text-text-primary">
                    {job.idempotencyKey}
                  </dd>
                </div>
              )}
              {job.scheduleId && (
                <div className="rounded border border-border-subtle bg-canvas p-3">
                  <dt className="text-text-muted">Schedule ID</dt>
                  <dd className="mt-1 truncate font-mono text-text-primary">{job.scheduleId}</dd>
                </div>
              )}
            </dl>
          </Card>

          {/* Payload Viewer */}
          <Card
            title="Payload"
            description="Configured job input payload"
            headerAction={
              <Button
                variant="secondary"
                size="sm"
                onClick={() => {
                  void copyText(JSON.stringify(job.payload ?? {}, null, 2), 'Payload JSON');
                }}
              >
                <Copy className="h-3.5 w-3.5" aria-hidden="true" />
                Copy JSON
              </Button>
            }
          >
            <pre className="overflow-x-auto rounded border border-border-subtle bg-canvas p-3 font-mono text-xs text-text-primary">
              {JSON.stringify(job.payload ?? {}, null, 2)}
            </pre>
          </Card>

          {/* Execution History */}
          <Card title="Execution History" description="Attempts ordered newest first">
            {executionsQuery.isLoading && (
              <div className="flex justify-center py-8">
                <LoadingSpinner label="Loading executions..." />
              </div>
            )}

            {executionsQuery.isError && (
              <ErrorBanner
                error={executionsQuery.error}
                onRetry={() => {
                  void executionsQuery.refetch();
                }}
              />
            )}

            {!executionsQuery.isLoading &&
              !executionsQuery.isError &&
              executionsQuery.data && (
                <div className="space-y-3">
                  <DataTable
                    columns={executionColumns}
                    rows={executionsQuery.data.executions}
                    getRowKey={(ex) => ex.id}
                    caption="Job execution history"
                    emptyState={
                      <EmptyState
                        title="No executions yet"
                        description="This job has not been claimed by a worker yet."
                      />
                    }
                  />
                  {executionsQuery.data.totalElements > 0 && (
                    <Pagination
                      page={executionsQuery.data.page}
                      totalPages={executionsQuery.data.totalPages}
                      totalElements={executionsQuery.data.totalElements}
                      hasNext={executionsQuery.data.hasNext}
                      onPageChange={setExecutionsPage}
                    />
                  )}
                </div>
              )}
          </Card>

          <CancelJobModal
            job={cancelOpen ? job : null}
            onClose={() => setCancelOpen(false)}
          />
        </>
      )}
    </div>
  );
}

