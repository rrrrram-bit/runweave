import { useState } from 'react';
import { useQuery } from '@tanstack/react-query';
import { ArrowRight, FlaskConical, Plus, RefreshCw } from 'lucide-react';
import { Link } from 'react-router-dom';
import {
  fetchAdminDashboardSummary,
  fetchUserDashboardSummary,
} from '../api/dashboard';
import { fetchJobs, jobKeys } from '../api/jobs';
import type {
  AdminDashboardSummary,
  JobStatus,
  OutboxStatus,
  UserDashboardSummary,
} from '../api/types';
import { useAuth } from '../auth/AuthContext';
import { CreateJobModal } from '../components/jobs/CreateJobModal';
import {
  Button,
  Card,
  EmptyState,
  ErrorBanner,
  LoadingSpinner,
  StatusBadge,
} from '../components/ui';

const JOB_STATUS_ORDER: JobStatus[] = [
  'RUNNING',
  'QUEUED',
  'PENDING',
  'RETRY_SCHEDULED',
  'COMPLETED',
  'DEAD_LETTER',
  'CANCELLED',
];

const OUTBOX_STATUS_ORDER: OutboxStatus[] = [
  'PENDING',
  'PROCESSING',
  'PUBLISHED',
  'FAILED',
];

function computeSuccessRate(counts: Record<JobStatus, number>): {
  label: string;
  hint: string;
} {
  const completed = counts.COMPLETED ?? 0;
  const deadLetter = counts.DEAD_LETTER ?? 0;
  const cancelled = counts.CANCELLED ?? 0;
  const terminal = completed + deadLetter + cancelled;
  if (terminal === 0) {
    return { label: '—', hint: 'No terminal executions yet' };
  }
  const pct = Math.round((completed / terminal) * 100);
  return {
    label: `${pct}%`,
    hint: `${completed} completed of ${terminal} terminal`,
  };
}

function KpiTile({
  label,
  value,
  hint,
}: {
  label: string;
  value: number | string;
  hint?: string;
}) {
  return (
    <div className="surface-highlight rounded-lg border border-border-subtle bg-surface p-4">
      <p className="text-xs font-medium text-text-secondary">{label}</p>
      <p className="mt-1.5 font-mono text-2xl font-semibold text-text-primary tabular-nums">
        {value}
      </p>
      {hint && <p className="mt-1 text-[11px] text-text-muted tabular-nums">{hint}</p>}
    </div>
  );
}

function JobStatusBreakdown({ counts }: { counts: Record<JobStatus, number> }) {
  return (
    <Card title="Job Status Breakdown" description="Authoritative PostgreSQL state distribution">
      <div className="grid grid-cols-2 gap-2.5 sm:grid-cols-4 lg:grid-cols-7">
        {JOB_STATUS_ORDER.map((status) => (
          <div
            key={status}
            className="rounded-md border border-border-subtle bg-canvas px-3 py-2.5"
          >
            <StatusBadge status={status} />
            <p className="mt-2 font-mono text-lg font-semibold text-text-primary tabular-nums">
              {counts[status] ?? 0}
            </p>
          </div>
        ))}
      </div>
    </Card>
  );
}

function RecentJobsCard({ onCreateJob }: { onCreateJob: () => void }) {
  const recentJobsQuery = useQuery({
    queryKey: jobKeys.list({ page: 0, size: 5 }),
    queryFn: () => fetchJobs({ page: 0, size: 5 }),
  });

  return (
    <Card
      title="Recent Job Activity"
      description="Latest 5 jobs submitted to the control plane"
      headerAction={
        <Link
          to="/jobs"
          className="inline-flex items-center gap-1 text-xs font-medium text-accent-primary hover:underline"
        >
          View all jobs
          <ArrowRight className="h-3.5 w-3.5" aria-hidden="true" />
        </Link>
      }
    >
      {recentJobsQuery.isLoading && <LoadingSpinner label="Loading recent jobs..." />}
      {recentJobsQuery.isError && (
        <ErrorBanner
          error={recentJobsQuery.error}
          onRetry={() => {
            void recentJobsQuery.refetch();
          }}
        />
      )}
      {!recentJobsQuery.isLoading && !recentJobsQuery.isError && recentJobsQuery.data && (
        recentJobsQuery.data.content.length === 0 ? (
          <EmptyState
            title="No recent job activity"
            description="Submit a job or open the Playground to run your first workload."
            action={
              <Button variant="primary" size="sm" onClick={onCreateJob}>
                <Plus className="h-3.5 w-3.5" aria-hidden="true" />
                Create Job
              </Button>
            }
          />
        ) : (
          <div className="divide-y divide-border-subtle">
            {recentJobsQuery.data.content.map((job) => (
              <div
                key={job.id}
                className="flex flex-wrap items-center justify-between gap-3 py-2.5 first:pt-0 last:pb-0"
              >
                <div className="min-w-0">
                  <Link
                    to={`/jobs/${job.id}`}
                    className="font-medium text-sm text-text-primary hover:text-accent-primary hover:underline"
                  >
                    {job.name}
                  </Link>
                  <p className="mt-0.5 font-mono text-[11px] text-text-muted">
                    {job.jobType} · {job.priority} · {new Date(job.createdAt).toLocaleString()}
                  </p>
                </div>
                <StatusBadge status={job.status} />
              </div>
            ))}
          </div>
        )
      )}
    </Card>
  );
}

function UserSummaryView({
  data,
  onCreateJob,
}: {
  data: UserDashboardSummary;
  onCreateJob: () => void;
}) {
  if (data.totalJobs === 0 && data.totalSchedules === 0) {
    return (
      <EmptyState
        title="No jobs or schedules yet"
        description="Your workspace has no recorded jobs or recurring schedules. Create a job or open the Worker Playground to get started."
        action={
          <div className="flex flex-wrap justify-center gap-2">
            <Button variant="primary" size="sm" onClick={onCreateJob}>
              <Plus className="h-3.5 w-3.5" aria-hidden="true" />
              Create Job
            </Button>
            <Link to="/app/playground">
              <Button variant="secondary" size="sm">
                <FlaskConical className="h-3.5 w-3.5" aria-hidden="true" />
                Open Playground
              </Button>
            </Link>
          </div>
        }
      />
    );
  }

  const queuedCount = (data.jobCountsByStatus.QUEUED ?? 0) + (data.jobCountsByStatus.PENDING ?? 0);
  const runningCount = data.jobCountsByStatus.RUNNING ?? 0;
  const completedCount = data.jobCountsByStatus.COMPLETED ?? 0;
  const failedCount = data.jobCountsByStatus.DEAD_LETTER ?? 0;
  const successRate = computeSuccessRate(data.jobCountsByStatus);

  return (
    <div className="space-y-4">
      <div className="grid grid-cols-2 gap-3 sm:grid-cols-3 lg:grid-cols-6">
        <KpiTile label="Total Jobs" value={data.totalJobs} hint="Scoped to your account" />
        <KpiTile label="Queued Jobs" value={queuedCount} hint="QUEUED + PENDING" />
        <KpiTile label="Running Jobs" value={runningCount} hint="Active leases" />
        <KpiTile label="Completed Jobs" value={completedCount} hint="Succeeded" />
        <KpiTile label="Failed Jobs" value={failedCount} hint="DEAD_LETTER" />
        <KpiTile
          label="Active Schedules"
          value={data.activeSchedules}
          hint={`${data.totalSchedules} total · Success ${successRate.label}`}
        />
      </div>

      <div className="grid grid-cols-1 gap-4 lg:grid-cols-3">
        <div className="lg:col-span-2">
          <RecentJobsCard onCreateJob={onCreateJob} />
        </div>
        <Card title="Execution Success Rate" description="Derived from terminal job states">
          <p className="font-mono text-3xl font-semibold text-text-primary tabular-nums">
            {successRate.label}
          </p>
          <p className="mt-1 text-xs text-text-secondary">{successRate.hint}</p>
          <div className="mt-4 flex flex-wrap gap-2 border-t border-border-subtle pt-4">
            <Button variant="primary" size="sm" onClick={onCreateJob}>
              <Plus className="h-3.5 w-3.5" aria-hidden="true" />
              Create Job
            </Button>
            <Link to="/app/playground">
              <Button variant="secondary" size="sm">
                <FlaskConical className="h-3.5 w-3.5" aria-hidden="true" />
                Open Playground
              </Button>
            </Link>
          </div>
        </Card>
      </div>

      <JobStatusBreakdown counts={data.jobCountsByStatus} />
    </div>
  );
}

function AdminSummaryView({
  data,
  onCreateJob,
}: {
  data: AdminDashboardSummary;
  onCreateJob: () => void;
}) {
  const queuedCount = (data.jobCountsByStatus.QUEUED ?? 0) + (data.jobCountsByStatus.PENDING ?? 0);
  const runningCount = data.jobCountsByStatus.RUNNING ?? 0;
  const completedCount = data.jobCountsByStatus.COMPLETED ?? 0;
  const failedCount = data.jobCountsByStatus.DEAD_LETTER ?? 0;
  const successRate = computeSuccessRate(data.jobCountsByStatus);

  return (
    <div className="space-y-4">
      <div className="grid grid-cols-2 gap-3 sm:grid-cols-3 lg:grid-cols-6">
        <KpiTile label="Global Jobs" value={data.totalJobs} hint="All users" />
        <KpiTile label="Queued / Running" value={`${queuedCount} / ${runningCount}`} hint="In flight" />
        <KpiTile label="Completed / Failed" value={`${completedCount} / ${failedCount}`} hint={`Success ${successRate.label}`} />
        <KpiTile label="Active Schedules" value={data.activeSchedules} hint="Enabled system-wide" />
        <KpiTile
          label="Available Worker Slots"
          value={data.workers.availableCapacity}
          hint={`${data.workers.activeWorkers} ACTIVE · ${data.workers.activeWorkerJobs} running`}
        />
        <KpiTile
          label="Unresolved DLQ"
          value={data.unresolvedDlqCount}
          hint={`Oldest outbox: ${data.outbox.oldestPendingAgeSeconds}s`}
        />
      </div>

      <JobStatusBreakdown counts={data.jobCountsByStatus} />

      <div className="grid grid-cols-1 gap-4 lg:grid-cols-2">
        <Card title="Worker Fleet Capacity" description="PostgreSQL worker accounting">
          <dl className="grid grid-cols-2 gap-3 text-xs">
            <div className="rounded-md border border-border-subtle bg-canvas p-3">
              <dt className="text-text-secondary">Active Workers</dt>
              <dd className="mt-1 font-mono text-base font-semibold text-text-primary tabular-nums">
                {data.workers.activeWorkers}
              </dd>
            </div>
            <div className="rounded-md border border-border-subtle bg-canvas p-3">
              <dt className="text-text-secondary">Draining / Offline</dt>
              <dd className="mt-1 font-mono text-base font-semibold text-text-primary tabular-nums">
                {data.workers.drainingWorkers} / {data.workers.offlineWorkers}
              </dd>
            </div>
            <div className="rounded-md border border-border-subtle bg-canvas p-3">
              <dt className="text-text-secondary">Active Capacity</dt>
              <dd className="mt-1 font-mono text-base font-semibold text-text-primary tabular-nums">
                {data.workers.activeWorkerCapacity}
              </dd>
            </div>
            <div className="rounded-md border border-border-subtle bg-canvas p-3">
              <dt className="text-text-secondary">Draining / Offline Jobs</dt>
              <dd className="mt-1 font-mono text-base font-semibold text-text-primary tabular-nums">
                {data.workers.drainingWorkerJobs} / {data.workers.offlineWorkerJobs}
              </dd>
            </div>
          </dl>
        </Card>

        <Card
          title="Transactional Outbox"
          description={`Oldest pending age: ${data.outbox.oldestPendingAgeSeconds}s`}
        >
          <div className="grid grid-cols-2 gap-2.5 sm:grid-cols-4">
            {OUTBOX_STATUS_ORDER.map((status) => (
              <div
                key={status}
                className="rounded-md border border-border-subtle bg-canvas px-3 py-2.5"
              >
                <StatusBadge status={status} />
                <p className="mt-2 font-mono text-lg font-semibold text-text-primary tabular-nums">
                  {data.outbox.countsByStatus[status] ?? 0}
                </p>
              </div>
            ))}
          </div>
        </Card>
      </div>

      <RecentJobsCard onCreateJob={onCreateJob} />
    </div>
  );
}

export function DashboardPage({ forceAdmin = false }: { forceAdmin?: boolean }) {
  const { user } = useAuth();
  const isAdminView = forceAdmin || user?.role === 'ADMIN';
  const [createOpen, setCreateOpen] = useState(false);

  const userQuery = useQuery({
    queryKey: ['dashboard', 'user', user?.id ?? 'anonymous'],
    queryFn: fetchUserDashboardSummary,
    enabled: Boolean(user) && !isAdminView,
  });

  const adminQuery = useQuery({
    queryKey: ['dashboard', 'admin', user?.id ?? 'anonymous'],
    queryFn: fetchAdminDashboardSummary,
    enabled: Boolean(user) && isAdminView,
  });

  const activeQuery = isAdminView ? adminQuery : userQuery;

  return (
    <div className="space-y-5">
      <div className="flex flex-wrap items-center justify-between gap-3">
        <div>
          <h1 className="text-xl font-semibold tracking-tight text-text-primary">
            {isAdminView ? 'System Operations Summary' : 'Workspace Dashboard'}
          </h1>
          <p className="mt-0.5 text-xs text-text-secondary">
            {isAdminView
              ? 'Cluster-wide job counts, worker fleet capacity, outbox lag, and DLQ status.'
              : 'Your job execution summary, success rate, and active recurring schedules.'}
          </p>
        </div>
        <div className="flex flex-wrap items-center gap-2">
          <Link to="/app/playground">
            <Button variant="secondary" size="sm">
              <FlaskConical className="h-3.5 w-3.5" aria-hidden="true" />
              Playground
            </Button>
          </Link>
          <Button variant="primary" size="sm" onClick={() => setCreateOpen(true)}>
            <Plus className="h-3.5 w-3.5" aria-hidden="true" />
            Create Job
          </Button>
          <Button
            variant="secondary"
            size="sm"
            isLoading={activeQuery.isFetching}
            onClick={() => {
              void activeQuery.refetch();
            }}
          >
            <RefreshCw className="h-3.5 w-3.5" aria-hidden="true" />
            Refresh
          </Button>
        </div>
      </div>

      {activeQuery.isLoading && (
        <div className="flex items-center justify-center rounded-lg border border-border-subtle bg-surface py-12">
          <LoadingSpinner label="Loading summary..." />
        </div>
      )}

      {activeQuery.isError && (
        <ErrorBanner
          error={activeQuery.error}
          onRetry={() => {
            void activeQuery.refetch();
          }}
        />
      )}

      {!activeQuery.isLoading && !activeQuery.isError && isAdminView && adminQuery.data && (
        <AdminSummaryView data={adminQuery.data} onCreateJob={() => setCreateOpen(true)} />
      )}

      {!activeQuery.isLoading && !activeQuery.isError && !isAdminView && userQuery.data && (
        <UserSummaryView data={userQuery.data} onCreateJob={() => setCreateOpen(true)} />
      )}

      <CreateJobModal open={createOpen} onClose={() => setCreateOpen(false)} />
    </div>
  );
}
