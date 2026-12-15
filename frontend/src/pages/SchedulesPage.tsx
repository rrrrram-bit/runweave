import { useState } from 'react';
import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query';
import { Pause, Play, Plus, RefreshCw, Trash2 } from 'lucide-react';
import {
  fetchSchedules,
  pauseSchedule,
  resumeSchedule,
  scheduleKeys,
} from '../api/schedules';
import type { ScheduleResponse } from '../api/types';
import {
  Button,
  DataTable,
  EmptyState,
  ErrorBanner,
  LoadingSpinner,
  Pagination,
  StatusBadge,
  useToast,
  type DataTableColumn,
} from '../components/ui';
import { CreateScheduleModal } from './CreateScheduleModal';
import { DeleteScheduleModal } from './DeleteScheduleModal';

const PAGE_SIZE = 20;

export function SchedulesPage() {
  const queryClient = useQueryClient();
  const { pushToast } = useToast();

  const [page, setPage] = useState(0);
  const [createOpen, setCreateOpen] = useState(false);
  const [deleteTarget, setDeleteTarget] = useState<ScheduleResponse | null>(null);
  const [actionError, setActionError] = useState<unknown>(null);

  const schedulesQuery = useQuery({
    queryKey: scheduleKeys.list(page, PAGE_SIZE),
    queryFn: () => fetchSchedules(page, PAGE_SIZE),
  });

  const pauseMutation = useMutation({
    mutationFn: (scheduleId: string) => pauseSchedule(scheduleId),
    onMutate: () => {
      setActionError(null);
    },
    onSuccess: (updated) => {
      void queryClient.invalidateQueries({ queryKey: scheduleKeys.lists() });
      void queryClient.invalidateQueries({ queryKey: ['dashboard'] });
      pushToast({
        tone: 'success',
        title: 'Schedule paused',
        description: `${updated.name} will not dispatch new runs until resumed.`,
      });
    },
    onError: (err) => {
      setActionError(err);
    },
  });

  const resumeMutation = useMutation({
    mutationFn: (scheduleId: string) => resumeSchedule(scheduleId),
    onMutate: () => {
      setActionError(null);
    },
    onSuccess: (updated) => {
      void queryClient.invalidateQueries({ queryKey: scheduleKeys.lists() });
      void queryClient.invalidateQueries({ queryKey: ['dashboard'] });
      pushToast({
        tone: 'success',
        title: 'Schedule resumed',
        description: `${updated.name} is active again.`,
      });
    },
    onError: (err) => {
      setActionError(err);
    },
  });

  const columns: DataTableColumn<ScheduleResponse>[] = [
    {
      key: 'name',
      header: 'Schedule Name',
      render: (schedule) => (
        <div>
          <p className="font-medium text-text-primary">{schedule.name}</p>
          <p className="font-mono text-[11px] text-text-muted">{schedule.misfirePolicy}</p>
        </div>
      ),
    },
    {
      key: 'jobType',
      header: 'Job Type',
      mono: true,
      render: (schedule) => schedule.jobType,
    },
    {
      key: 'priority',
      header: 'Priority',
      mono: true,
      render: (schedule) => schedule.priority,
    },
    {
      key: 'cronExpression',
      header: 'Cron',
      mono: true,
      render: (schedule) => schedule.cronExpression,
    },
    {
      key: 'timezone',
      header: 'Timezone',
      mono: true,
      render: (schedule) => schedule.timezone,
    },
    {
      key: 'status',
      header: 'Status',
      render: (schedule) => (
        <StatusBadge status={schedule.isActive ? 'ACTIVE' : 'PAUSED'} />
      ),
    },
    {
      key: 'lastRunAt',
      header: 'Last Run',
      mono: true,
      tabular: true,
      render: (schedule) =>
        schedule.lastRunAt ? new Date(schedule.lastRunAt).toLocaleString() : 'Never',
    },
    {
      key: 'nextRunAt',
      header: 'Next Run',
      mono: true,
      tabular: true,
      render: (schedule) =>
        schedule.nextRunAt ? new Date(schedule.nextRunAt).toLocaleString() : '—',
    },
    {
      key: 'actions',
      header: 'Actions',
      align: 'right',
      render: (schedule) => {
        const isPausingThis =
          pauseMutation.isPending && pauseMutation.variables === schedule.id;
        const isResumingThis =
          resumeMutation.isPending && resumeMutation.variables === schedule.id;

        return (
          <div className="inline-flex items-center gap-2">
            {schedule.isActive ? (
              <Button
                variant="secondary"
                size="sm"
                isLoading={isPausingThis}
                disabled={resumeMutation.isPending}
                onClick={() => pauseMutation.mutate(schedule.id)}
              >
                <Pause className="h-3.5 w-3.5" aria-hidden="true" />
                Pause
              </Button>
            ) : (
              <Button
                variant="secondary"
                size="sm"
                isLoading={isResumingThis}
                disabled={pauseMutation.isPending}
                onClick={() => resumeMutation.mutate(schedule.id)}
              >
                <Play className="h-3.5 w-3.5" aria-hidden="true" />
                Resume
              </Button>
            )}
            <Button
              variant="danger"
              size="sm"
              onClick={() => setDeleteTarget(schedule)}
            >
              <Trash2 className="h-3.5 w-3.5" aria-hidden="true" />
              Delete
            </Button>
          </div>
        );
      },
    },
  ];

  return (
    <div className="space-y-4">
      <div className="flex flex-wrap items-center justify-between gap-3">
        <div>
          <h1 className="text-lg font-semibold tracking-tight text-text-primary">Schedules</h1>
          <p className="mt-0.5 text-xs text-text-secondary">
            Recurring 6-field Spring cron schedules, pause/resume controls, and misfire policies.
          </p>
        </div>
        <div className="flex items-center gap-2">
          <Button
            variant="secondary"
            size="sm"
            isLoading={schedulesQuery.isFetching && !schedulesQuery.isLoading}
            onClick={() => {
              void schedulesQuery.refetch();
            }}
          >
            <RefreshCw className="h-3.5 w-3.5" aria-hidden="true" />
            Refresh
          </Button>
          <Button variant="primary" size="sm" onClick={() => setCreateOpen(true)}>
            <Plus className="h-3.5 w-3.5" aria-hidden="true" />
            Create Schedule
          </Button>
        </div>
      </div>

      {actionError !== null && (
        <ErrorBanner error={actionError} title="Schedule Action Failed" />
      )}

      {schedulesQuery.isLoading && (
        <div className="flex items-center justify-center rounded-md border border-border-subtle bg-surface py-12">
          <LoadingSpinner label="Loading schedules..." />
        </div>
      )}

      {schedulesQuery.isError && (
        <ErrorBanner
          error={schedulesQuery.error}
          onRetry={() => {
            void schedulesQuery.refetch();
          }}
        />
      )}

      {!schedulesQuery.isLoading && !schedulesQuery.isError && schedulesQuery.data && (
        <div className="space-y-3">
          <DataTable
            columns={columns}
            rows={schedulesQuery.data.content}
            getRowKey={(schedule) => schedule.id}
            caption="Schedules list"
            emptyState={
              <EmptyState
                title="No schedules yet"
                description="Create your first recurring cron schedule to automate periodic jobs."
                action={
                  <Button variant="primary" size="sm" onClick={() => setCreateOpen(true)}>
                    Create Schedule
                  </Button>
                }
              />
            }
          />

          {schedulesQuery.data.totalElements > 0 && (
            <Pagination
              page={schedulesQuery.data.number}
              totalPages={schedulesQuery.data.totalPages}
              totalElements={schedulesQuery.data.totalElements}
              hasNext={!schedulesQuery.data.last}
              onPageChange={setPage}
            />
          )}
        </div>
      )}

      <CreateScheduleModal open={createOpen} onClose={() => setCreateOpen(false)} />
      <DeleteScheduleModal schedule={deleteTarget} onClose={() => setDeleteTarget(null)} />
    </div>
  );
}
