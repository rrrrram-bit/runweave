import { useState } from 'react';
import { useQuery } from '@tanstack/react-query';
import { RefreshCw } from 'lucide-react';
import { adminKeys, fetchWorkers } from '../../api/admin';
import type { WorkerResponse } from '../../api/types';
import {
  Button,
  DataTable,
  EmptyState,
  ErrorBanner,
  LoadingSpinner,
  Pagination,
  StatusBadge,
  type DataTableColumn,
} from '../../components/ui';

const PAGE_SIZE = 20;

export function WorkersPage() {
  const [page, setPage] = useState(0);

  const workersQuery = useQuery({
    queryKey: adminKeys.workers(page, PAGE_SIZE),
    queryFn: () => fetchWorkers(page, PAGE_SIZE),
  });

  const columns: DataTableColumn<WorkerResponse>[] = [
    {
      key: 'id',
      header: 'Worker ID',
      mono: true,
      render: (w) => <span className="font-medium text-text-primary">{w.id}</span>,
    },
    {
      key: 'hostname',
      header: 'Hostname',
      mono: true,
      render: (w) => w.hostname,
    },
    {
      key: 'status',
      header: 'Status',
      render: (w) => <StatusBadge status={w.status} />,
    },
    {
      key: 'capacity',
      header: 'Active / Max',
      align: 'right',
      mono: true,
      tabular: true,
      render: (w) => `${w.activeJobs} / ${w.maxConcurrency}`,
    },
    {
      key: 'version',
      header: 'Version',
      mono: true,
      render: (w) => w.version,
    },
    {
      key: 'lastHeartbeatAt',
      header: 'Last Heartbeat',
      mono: true,
      tabular: true,
      render: (w) =>
        `${new Date(w.lastHeartbeatAt).toLocaleString()} (${w.heartbeatAgeSeconds}s ago)`,
    },
    {
      key: 'heartbeatHealthy',
      header: 'Health',
      render: (w) => <StatusBadge status={w.heartbeatHealthy ? 'UP' : 'DOWN'} />,
    },
  ];

  return (
    <div className="space-y-4">
      <div className="flex flex-wrap items-center justify-between gap-3">
        <div>
          <h1 className="text-xl font-semibold tracking-tight text-text-primary">Workers</h1>
          <p className="mt-0.5 text-xs text-text-secondary">
            Registered worker fleet capacity and PostgreSQL heartbeat health from{' '}
            <code className="font-mono">GET /api/v1/workers</code>.
          </p>
        </div>
        <Button
          variant="secondary"
          size="sm"
          isLoading={workersQuery.isFetching && !workersQuery.isLoading}
          onClick={() => {
            void workersQuery.refetch();
          }}
        >
          <RefreshCw className="h-3.5 w-3.5" aria-hidden="true" />
          Refresh
        </Button>
      </div>

      {workersQuery.isLoading && (
        <div className="flex items-center justify-center rounded-lg border border-border-subtle bg-surface py-12">
          <LoadingSpinner label="Loading workers..." />
        </div>
      )}

      {workersQuery.isError && (
        <ErrorBanner
          error={workersQuery.error}
          onRetry={() => {
            void workersQuery.refetch();
          }}
        />
      )}

      {!workersQuery.isLoading && !workersQuery.isError && workersQuery.data && (
        <div className="space-y-3">
          <DataTable
            columns={columns}
            rows={workersQuery.data.workers}
            getRowKey={(w) => w.id}
            caption="Workers list"
            emptyState={
              <EmptyState
                title="No workers registered"
                description="No active, draining, or offline workers are currently recorded in PostgreSQL."
              />
            }
          />
          {workersQuery.data.totalElements > 0 && (
            <Pagination
              page={workersQuery.data.page}
              totalPages={workersQuery.data.totalPages}
              totalElements={workersQuery.data.totalElements}
              hasNext={workersQuery.data.hasNext}
              onPageChange={setPage}
            />
          )}
        </div>
      )}
    </div>
  );
}
