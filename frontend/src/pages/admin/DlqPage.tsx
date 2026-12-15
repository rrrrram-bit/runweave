import { useId, useState } from 'react';
import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query';
import { RefreshCw, RotateCcw } from 'lucide-react';
import { Link } from 'react-router-dom';
import { adminKeys, fetchDlqEntries, replayDlqEntry } from '../../api/admin';
import type { DlqEntryResponse } from '../../api/types';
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

export function DlqPage() {
  const filterId = useId();
  const queryClient = useQueryClient();
  const { pushToast } = useToast();

  const [unresolvedOnly, setUnresolvedOnly] = useState(true);
  const [page, setPage] = useState(0);
  const [actionError, setActionError] = useState<unknown>(null);

  const dlqQuery = useQuery({
    queryKey: adminKeys.dlq(unresolvedOnly, page, PAGE_SIZE),
    queryFn: () => fetchDlqEntries(unresolvedOnly, page, PAGE_SIZE),
  });

  const replayMutation = useMutation({
    mutationFn: (dlqId: string) => replayDlqEntry(dlqId),
    onMutate: () => setActionError(null),
    onSuccess: (res) => {
      void queryClient.invalidateQueries({ queryKey: ['admin', 'dlq'] });
      void queryClient.invalidateQueries({ queryKey: ['dashboard'] });
      pushToast({
        tone: 'success',
        title: 'DLQ entry replayed',
        description: `Job ${res.jobId} transitioned to ${res.status}.`,
      });
    },
    onError: (err) => setActionError(err),
  });

  const columns: DataTableColumn<DlqEntryResponse>[] = [
    {
      key: 'jobId',
      header: 'Job ID',
      mono: true,
      render: (entry) => (
        <Link to={`/jobs/${entry.jobId}`} className="text-accent-primary hover:underline">
          {entry.jobId}
        </Link>
      ),
    },
    {
      key: 'failureReason',
      header: 'Failure Reason',
      render: (entry) => (
        <span className="block max-w-xs truncate text-xs text-text-primary">
          {entry.failureReason}
        </span>
      ),
    },
    {
      key: 'totalAttempts',
      header: 'Attempts',
      align: 'right',
      mono: true,
      tabular: true,
      render: (entry) => entry.totalAttempts,
    },
    {
      key: 'failedAt',
      header: 'Failed At',
      mono: true,
      tabular: true,
      render: (entry) => new Date(entry.failedAt).toLocaleString(),
    },
    {
      key: 'status',
      header: 'Resolution',
      render: (entry) => (
        <StatusBadge status={entry.reprocessedAt ? 'COMPLETED' : 'DEAD_LETTER'} />
      ),
    },
    {
      key: 'actions',
      header: 'Actions',
      align: 'right',
      render: (entry) =>
        entry.reprocessedAt ? (
          <span className="font-mono text-xs text-text-muted">Replayed</span>
        ) : (
          <Button
            variant="secondary"
            size="sm"
            isLoading={replayMutation.isPending && replayMutation.variables === entry.id}
            onClick={() => replayMutation.mutate(entry.id)}
          >
            <RotateCcw className="h-3.5 w-3.5" aria-hidden="true" />
            Replay
          </Button>
        ),
    },
  ];

  return (
    <div className="space-y-4">
      <div className="flex flex-wrap items-center justify-between gap-3">
        <div>
          <h1 className="text-xl font-semibold tracking-tight text-text-primary">
            Dead Letter Queue
          </h1>
          <p className="mt-0.5 text-xs text-text-secondary">
            Failed job inspection and transactional replay via{' '}
            <code className="font-mono">/api/v1/dlq</code>.
          </p>
        </div>
        <Button
          variant="secondary"
          size="sm"
          isLoading={dlqQuery.isFetching && !dlqQuery.isLoading}
          onClick={() => {
            void dlqQuery.refetch();
          }}
        >
          <RefreshCw className="h-3.5 w-3.5" aria-hidden="true" />
          Refresh
        </Button>
      </div>

      <Card>
        <div className="flex items-center gap-2">
          <input
            id={filterId}
            type="checkbox"
            checked={unresolvedOnly}
            onChange={(e) => {
              setUnresolvedOnly(e.target.checked);
              setPage(0);
            }}
            className="rounded border-border-subtle"
          />
          <label htmlFor={filterId} className="text-xs font-medium text-text-primary cursor-pointer">
            Show unresolved entries only
          </label>
        </div>
      </Card>

      {actionError !== null && <ErrorBanner error={actionError} title="Replay Failed" />}

      {dlqQuery.isLoading && (
        <div className="flex items-center justify-center rounded-lg border border-border-subtle bg-surface py-12">
          <LoadingSpinner label="Loading DLQ entries..." />
        </div>
      )}

      {dlqQuery.isError && (
        <ErrorBanner
          error={dlqQuery.error}
          onRetry={() => {
            void dlqQuery.refetch();
          }}
        />
      )}

      {!dlqQuery.isLoading && !dlqQuery.isError && dlqQuery.data && (
        <div className="space-y-3">
          <DataTable
            columns={columns}
            rows={dlqQuery.data.entries}
            getRowKey={(e) => e.id}
            caption="Dead Letter Queue entries"
            emptyState={
              <EmptyState
                title="No DLQ entries"
                description={
                  unresolvedOnly
                    ? 'All dead-lettered jobs have been replayed or resolved.'
                    : 'No Dead Letter Queue entries recorded.'
                }
              />
            }
          />
          {dlqQuery.data.totalElements > 0 && (
            <Pagination
              page={dlqQuery.data.page}
              totalPages={dlqQuery.data.totalPages}
              totalElements={dlqQuery.data.totalElements}
              hasNext={dlqQuery.data.hasNext}
              onPageChange={setPage}
            />
          )}
        </div>
      )}
    </div>
  );
}
