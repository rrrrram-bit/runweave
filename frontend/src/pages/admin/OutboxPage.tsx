import { useId, useState } from 'react';
import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query';
import { RefreshCw, RotateCw } from 'lucide-react';
import { adminKeys, fetchOutboxEvents, retryOutboxEvent } from '../../api/admin';
import type { OutboxEventResponse, OutboxStatus } from '../../api/types';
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

const PAGE_SIZE = 20;
const OUTBOX_STATUSES: OutboxStatus[] = ['PENDING', 'PROCESSING', 'PUBLISHED', 'FAILED'];

export function OutboxPage() {
  const statusFilterId = useId();
  const queryClient = useQueryClient();
  const { pushToast } = useToast();

  const [statusFilter, setStatusFilter] = useState<OutboxStatus | 'ALL'>('ALL');
  const [page, setPage] = useState(0);
  const [actionError, setActionError] = useState<unknown>(null);

  const outboxQuery = useQuery({
    queryKey: adminKeys.outbox(statusFilter, page, PAGE_SIZE),
    queryFn: () => fetchOutboxEvents(statusFilter, page, PAGE_SIZE),
  });

  const retryMutation = useMutation({
    mutationFn: (eventId: string) => retryOutboxEvent(eventId),
    onMutate: () => setActionError(null),
    onSuccess: (res) => {
      void queryClient.invalidateQueries({ queryKey: ['admin', 'outbox'] });
      void queryClient.invalidateQueries({ queryKey: ['dashboard'] });
      pushToast({
        tone: 'success',
        title: 'Outbox event queued for retry',
        description: `Event ${res.id} is now ${res.status}.`,
      });
    },
    onError: (err) => setActionError(err),
  });

  const columns: DataTableColumn<OutboxEventResponse>[] = [
    {
      key: 'eventType',
      header: 'Event Type',
      mono: true,
      render: (ev) => <span className="font-medium text-text-primary">{ev.eventType}</span>,
    },
    {
      key: 'aggregateType',
      header: 'Aggregate',
      mono: true,
      render: (ev) => `${ev.aggregateType}:${ev.aggregateId.slice(0, 8)}`,
    },
    {
      key: 'status',
      header: 'Status',
      render: (ev) => <StatusBadge status={ev.status} />,
    },
    {
      key: 'retryCount',
      header: 'Retries',
      align: 'right',
      mono: true,
      tabular: true,
      render: (ev) => `${ev.retryCount} / ${ev.maxRetries}`,
    },
    {
      key: 'lastError',
      header: 'Last Error',
      render: (ev) => (
        <span className="block max-w-xs truncate text-xs text-text-secondary">
          {ev.lastError ?? '—'}
        </span>
      ),
    },
    {
      key: 'createdAt',
      header: 'Created',
      mono: true,
      tabular: true,
      render: (ev) => new Date(ev.createdAt).toLocaleString(),
    },
    {
      key: 'actions',
      header: 'Actions',
      align: 'right',
      render: (ev) =>
        ev.status === 'FAILED' ? (
          <Button
            variant="secondary"
            size="sm"
            isLoading={retryMutation.isPending && retryMutation.variables === ev.id}
            onClick={() => retryMutation.mutate(ev.id)}
          >
            <RotateCw className="h-3.5 w-3.5" aria-hidden="true" />
            Retry
          </Button>
        ) : (
          <span className="font-mono text-xs text-text-muted">—</span>
        ),
    },
  ];

  return (
    <div className="space-y-4">
      <div className="flex flex-wrap items-center justify-between gap-3">
        <div>
          <h1 className="text-xl font-semibold tracking-tight text-text-primary">Outbox</h1>
          <p className="mt-0.5 text-xs text-text-secondary">
            Transactional outbox event inspection and manual retry for{' '}
            <code className="font-mono">FAILED</code> events.
          </p>
        </div>
        <Button
          variant="secondary"
          size="sm"
          isLoading={outboxQuery.isFetching && !outboxQuery.isLoading}
          onClick={() => {
            void outboxQuery.refetch();
          }}
        >
          <RefreshCw className="h-3.5 w-3.5" aria-hidden="true" />
          Refresh
        </Button>
      </div>

      <Card>
        <div className="flex items-end gap-3">
          <div className="space-y-1">
            <label htmlFor={statusFilterId} className="block text-xs font-medium text-text-secondary">
              Status
            </label>
            <select
              id={statusFilterId}
              value={statusFilter}
              onChange={(e) => {
                setStatusFilter(e.target.value as OutboxStatus | 'ALL');
                setPage(0);
              }}
              className="h-8 rounded border border-border-subtle bg-canvas px-2.5 font-mono text-xs text-text-primary"
            >
              <option value="ALL">All Statuses</option>
              {OUTBOX_STATUSES.map((s) => (
                <option key={s} value={s}>
                  {s}
                </option>
              ))}
            </select>
          </div>
        </div>
      </Card>

      {actionError !== null && <ErrorBanner error={actionError} title="Outbox Retry Failed" />}

      {outboxQuery.isLoading && (
        <div className="flex items-center justify-center rounded-lg border border-border-subtle bg-surface py-12">
          <LoadingSpinner label="Loading outbox events..." />
        </div>
      )}

      {outboxQuery.isError && (
        <ErrorBanner
          error={outboxQuery.error}
          onRetry={() => {
            void outboxQuery.refetch();
          }}
        />
      )}

      {!outboxQuery.isLoading && !outboxQuery.isError && outboxQuery.data && (
        <div className="space-y-3">
          <DataTable
            columns={columns}
            rows={outboxQuery.data.events}
            getRowKey={(e) => e.id}
            caption="Outbox events"
            emptyState={
              <EmptyState
                title="No outbox events"
                description="No outbox events match the selected status filter."
              />
            }
          />
          {outboxQuery.data.totalElements > 0 && (
            <Pagination
              page={outboxQuery.data.page}
              totalPages={outboxQuery.data.totalPages}
              totalElements={outboxQuery.data.totalElements}
              hasNext={outboxQuery.data.hasNext}
              onPageChange={setPage}
            />
          )}
        </div>
      )}
    </div>
  );
}
