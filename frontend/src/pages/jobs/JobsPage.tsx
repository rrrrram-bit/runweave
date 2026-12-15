import { useId, useState } from 'react';
import { useQuery } from '@tanstack/react-query';
import { Plus, RefreshCw } from 'lucide-react';
import { Link } from 'react-router-dom';
import { fetchJobs, jobKeys, type JobListFilters } from '../../api/jobs';
import type { JobPriority, JobResponse, JobStatus, JobType } from '../../api/types';
import { CancelJobModal, isJobCancellable } from '../../components/jobs/CancelJobModal';
import { CreateJobModal } from '../../components/jobs/CreateJobModal';
import {
  Button,
  Card,
  DataTable,
  EmptyState,
  ErrorBanner,
  LoadingSpinner,
  Pagination,
  StatusBadge,
  type DataTableColumn,
} from '../../components/ui';

const PAGE_SIZE = 20;

const JOB_STATUSES: JobStatus[] = [
  'PENDING',
  'QUEUED',
  'RUNNING',
  'RETRY_SCHEDULED',
  'COMPLETED',
  'DEAD_LETTER',
  'CANCELLED',
];

const JOB_PRIORITIES: JobPriority[] = ['CRITICAL', 'HIGH', 'NORMAL', 'LOW'];
const JOB_TYPES: JobType[] = ['HTTP_WEBHOOK', 'DATA_SYNC', 'REPORT_GENERATION'];

export function JobsPage() {
  const statusFilterId = useId();
  const priorityFilterId = useId();
  const typeFilterId = useId();

  const [page, setPage] = useState(0);
  const [statusFilter, setStatusFilter] = useState<JobStatus | 'ALL'>('ALL');
  const [priorityFilter, setPriorityFilter] = useState<JobPriority | 'ALL'>('ALL');
  const [jobTypeFilter, setJobTypeFilter] = useState<JobType | 'ALL'>('ALL');
  const [createOpen, setCreateOpen] = useState(false);
  const [cancelTarget, setCancelTarget] = useState<JobResponse | null>(null);

  const hasActiveFilters =
    statusFilter !== 'ALL' || priorityFilter !== 'ALL' || jobTypeFilter !== 'ALL';

  const filters: JobListFilters = {
    page,
    size: PAGE_SIZE,
    status: statusFilter,
    priority: priorityFilter,
    jobType: jobTypeFilter,
  };

  const jobsQuery = useQuery({
    queryKey: jobKeys.list(filters),
    queryFn: () => fetchJobs(filters),
  });

  const handleClearFilters = () => {
    setStatusFilter('ALL');
    setPriorityFilter('ALL');
    setJobTypeFilter('ALL');
    setPage(0);
  };

  const columns: DataTableColumn<JobResponse>[] = [
    {
      key: 'name',
      header: 'Job Name',
      render: (job) => (
        <Link
          to={`/jobs/${job.id}`}
          className="font-medium text-accent-primary hover:underline"
        >
          {job.name}
        </Link>
      ),
    },
    {
      key: 'jobType',
      header: 'Job Type',
      mono: true,
      render: (job) => job.jobType,
    },
    {
      key: 'priority',
      header: 'Priority',
      mono: true,
      render: (job) => job.priority,
    },
    {
      key: 'status',
      header: 'Status',
      render: (job) => <StatusBadge status={job.status} />,
    },
    {
      key: 'scheduleType',
      header: 'Schedule',
      mono: true,
      render: (job) => job.scheduleType,
    },
    {
      key: 'retryCount',
      header: 'Retries',
      align: 'right',
      mono: true,
      tabular: true,
      render: (job) => `${job.retryCount} / ${job.maxRetries}`,
    },
    {
      key: 'createdAt',
      header: 'Created',
      mono: true,
      tabular: true,
      render: (job) => new Date(job.createdAt).toLocaleString(),
    },
    {
      key: 'actions',
      header: 'Actions',
      align: 'right',
      render: (job) => (
        <div className="inline-flex items-center gap-2">
          <Link
            to={`/jobs/${job.id}`}
            className="rounded border border-border-subtle bg-canvas px-2 py-1 text-xs font-medium text-text-primary hover:bg-hover"
          >
            View
          </Link>
          {isJobCancellable(job.status) && (
            <Button
              variant="danger"
              size="sm"
              onClick={() => setCancelTarget(job)}
            >
              Cancel
            </Button>
          )}
        </div>
      ),
    },
  ];

  return (
    <div className="space-y-4">
      <div className="flex flex-wrap items-center justify-between gap-3">
        <div>
          <h1 className="text-lg font-semibold tracking-tight text-text-primary">Jobs</h1>
          <p className="mt-0.5 text-xs text-text-secondary">
            Orchestrated workloads backed by PostgreSQL state and transactional outbox dispatch.
          </p>
        </div>
        <div className="flex items-center gap-2">
          <Button
            variant="secondary"
            size="sm"
            isLoading={jobsQuery.isFetching && !jobsQuery.isLoading}
            onClick={() => {
              void jobsQuery.refetch();
            }}
          >
            <RefreshCw className="h-3.5 w-3.5" aria-hidden="true" />
            Refresh
          </Button>
          <Button variant="primary" size="sm" onClick={() => setCreateOpen(true)}>
            <Plus className="h-3.5 w-3.5" aria-hidden="true" />
            Create Job
          </Button>
        </div>
      </div>

      {/* Filters */}
      <Card>
        <div className="flex flex-wrap items-end gap-3">
          <div className="space-y-1">
            <label
              htmlFor={statusFilterId}
              className="block text-xs font-medium text-text-secondary"
            >
              Status
            </label>
            <select
              id={statusFilterId}
              value={statusFilter}
              onChange={(e) => {
                setStatusFilter(e.target.value as JobStatus | 'ALL');
                setPage(0);
              }}
              className="h-8 rounded border border-border-subtle bg-canvas px-2.5 font-mono text-xs text-text-primary"
            >
              <option value="ALL">All Statuses</option>
              {JOB_STATUSES.map((s) => (
                <option key={s} value={s}>
                  {s}
                </option>
              ))}
            </select>
          </div>

          <div className="space-y-1">
            <label
              htmlFor={priorityFilterId}
              className="block text-xs font-medium text-text-secondary"
            >
              Priority
            </label>
            <select
              id={priorityFilterId}
              value={priorityFilter}
              onChange={(e) => {
                setPriorityFilter(e.target.value as JobPriority | 'ALL');
                setPage(0);
              }}
              className="h-8 rounded border border-border-subtle bg-canvas px-2.5 font-mono text-xs text-text-primary"
            >
              <option value="ALL">All Priorities</option>
              {JOB_PRIORITIES.map((p) => (
                <option key={p} value={p}>
                  {p}
                </option>
              ))}
            </select>
          </div>

          <div className="space-y-1">
            <label
              htmlFor={typeFilterId}
              className="block text-xs font-medium text-text-secondary"
            >
              Job Type
            </label>
            <select
              id={typeFilterId}
              value={jobTypeFilter}
              onChange={(e) => {
                setJobTypeFilter(e.target.value as JobType | 'ALL');
                setPage(0);
              }}
              className="h-8 rounded border border-border-subtle bg-canvas px-2.5 font-mono text-xs text-text-primary"
            >
              <option value="ALL">All Types</option>
              {JOB_TYPES.map((t) => (
                <option key={t} value={t}>
                  {t}
                </option>
              ))}
            </select>
          </div>

          {hasActiveFilters && (
            <Button variant="ghost" size="sm" onClick={handleClearFilters}>
              Clear Filters
            </Button>
          )}
        </div>
      </Card>

      {jobsQuery.isLoading && (
        <div className="flex items-center justify-center rounded-md border border-border-subtle bg-surface py-12">
          <LoadingSpinner label="Loading jobs..." />
        </div>
      )}

      {jobsQuery.isError && (
        <ErrorBanner
          error={jobsQuery.error}
          onRetry={() => {
            void jobsQuery.refetch();
          }}
        />
      )}

      {!jobsQuery.isLoading && !jobsQuery.isError && jobsQuery.data && (
        <div className="space-y-3">
          <DataTable
            columns={columns}
            rows={jobsQuery.data.content}
            getRowKey={(job) => job.id}
            caption="Jobs list"
            emptyState={
              hasActiveFilters ? (
                <EmptyState
                  title="No matching jobs"
                  description="No jobs match the currently selected status, priority, or type filters."
                  action={
                    <Button variant="secondary" size="sm" onClick={handleClearFilters}>
                      Clear Filters
                    </Button>
                  }
                />
              ) : (
                <EmptyState
                  title="No jobs yet"
                  description="Create your first immediate or delayed job to begin orchestrating work."
                  action={
                    <Button variant="primary" size="sm" onClick={() => setCreateOpen(true)}>
                      Create Job
                    </Button>
                  }
                />
              )
            }
          />

          {jobsQuery.data.totalElements > 0 && (
            <Pagination
              page={jobsQuery.data.number}
              totalPages={jobsQuery.data.totalPages}
              totalElements={jobsQuery.data.totalElements}
              hasNext={!jobsQuery.data.last}
              onPageChange={setPage}
            />
          )}
        </div>
      )}

      <CreateJobModal open={createOpen} onClose={() => setCreateOpen(false)} />
      <CancelJobModal job={cancelTarget} onClose={() => setCancelTarget(null)} />
    </div>
  );
}

