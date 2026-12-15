import { useMemo, useState } from 'react';
import { useInfiniteQuery } from '@tanstack/react-query';
import { ArrowLeft, ChevronDown, ChevronRight, RefreshCw } from 'lucide-react';
import { Link, useLocation, useParams } from 'react-router-dom';
import { fetchExecutionLogs, jobKeys } from '../../api/jobs';
import type { JobLogEntry, LogLevel } from '../../api/types';
import {
  Button,
  Card,
  EmptyState,
  ErrorBanner,
  LoadingSpinner,
} from '../../components/ui';

const LOG_PAGE_LIMIT = 100;

const LEVEL_STYLES: Record<LogLevel, string> = {
  DEBUG: 'border-border-subtle bg-hover text-text-secondary',
  INFO: 'border-accent-primary/35 bg-accent-primary/10 text-accent-primary',
  WARN: 'border-status-warning/35 bg-status-warning/10 text-status-warning',
  ERROR: 'border-status-danger/35 bg-status-danger/10 text-status-danger',
};

function LogRow({ entry }: { entry: JobLogEntry }) {
  const [expanded, setExpanded] = useState(false);
  const hasMetadata = Boolean(entry.metadata && Object.keys(entry.metadata).length > 0);

  return (
    <div className="border-b border-border-subtle px-3 py-2 text-xs last:border-b-0 hover:bg-hover/60">
      <div className="flex flex-wrap items-start gap-2.5">
        <span className="shrink-0 font-mono text-[11px] text-text-muted tabular-nums">
          {new Date(entry.loggedAt).toLocaleString()}
        </span>
        <span
          className={`shrink-0 rounded border px-1.5 py-0.5 font-mono text-[10px] font-semibold ${LEVEL_STYLES[entry.level]}`}
        >
          {entry.level}
        </span>
        <span className="min-w-0 flex-1 break-words font-mono text-text-primary">
          {entry.message}
        </span>
        {hasMetadata && (
          <button
            type="button"
            onClick={() => setExpanded((prev) => !prev)}
            aria-expanded={expanded}
            className="inline-flex shrink-0 items-center gap-1 rounded border border-border-subtle bg-canvas px-1.5 py-0.5 font-mono text-[10px] text-text-secondary hover:text-text-primary cursor-pointer"
          >
            {expanded ? (
              <ChevronDown className="h-3 w-3" aria-hidden="true" />
            ) : (
              <ChevronRight className="h-3 w-3" aria-hidden="true" />
            )}
            Metadata
          </button>
        )}
      </div>

      {hasMetadata && expanded && (
        <pre className="mt-2 overflow-x-auto rounded border border-border-subtle bg-canvas p-2 font-mono text-[11px] text-text-secondary">
          {JSON.stringify(entry.metadata, null, 2)}
        </pre>
      )}
    </div>
  );
}

export function ExecutionLogsPage() {
  const { executionId = '' } = useParams<{ executionId: string }>();
  const location = useLocation();
  const routeState = location.state as { jobId?: string; jobName?: string } | null;

  const logsQuery = useInfiniteQuery({
    queryKey: jobKeys.logs(executionId),
    initialPageParam: 0,
    queryFn: ({ pageParam }) => fetchExecutionLogs(executionId, pageParam, LOG_PAGE_LIMIT),
    getNextPageParam: (lastPage, _allPages, lastPageParam) => {
      if (
        lastPage.logs.length === 0 ||
        lastPage.nextCursor === null ||
        lastPage.nextCursor <= lastPageParam
      ) {
        return undefined;
      }
      return lastPage.nextCursor;
    },
    enabled: Boolean(executionId),
  });

  // Flatten pages and deduplicate defensively by stable log ID
  const entries = useMemo(() => {
    if (!logsQuery.data) {
      return [];
    }
    const seen = new Set<number>();
    const result: JobLogEntry[] = [];
    for (const page of logsQuery.data.pages) {
      for (const entry of page.logs) {
        if (!seen.has(entry.id)) {
          seen.add(entry.id);
          result.push(entry);
        }
      }
    }
    return result;
  }, [logsQuery.data]);

  return (
    <div className="space-y-4">
      <div className="flex flex-wrap items-center justify-between gap-3">
        <div className="space-y-1">
          {routeState?.jobId ? (
            <Link
              to={`/jobs/${routeState.jobId}`}
              className="inline-flex items-center gap-1.5 text-xs text-text-secondary hover:text-text-primary"
            >
              <ArrowLeft className="h-3.5 w-3.5" aria-hidden="true" />
              Back to {routeState.jobName ? routeState.jobName : 'Job Detail'}
            </Link>
          ) : (
            <Link
              to="/jobs"
              className="inline-flex items-center gap-1.5 text-xs text-text-secondary hover:text-text-primary"
            >
              <ArrowLeft className="h-3.5 w-3.5" aria-hidden="true" />
              Back to Jobs
            </Link>
          )}

          <h1 className="text-lg font-semibold tracking-tight text-text-primary">
            Execution Logs
          </h1>
          <p className="font-mono text-xs text-text-secondary">
            Execution ID: <span className="text-text-primary">{executionId}</span>
          </p>
        </div>

        <Button
          variant="secondary"
          size="sm"
          isLoading={logsQuery.isFetching && !logsQuery.isLoading && !logsQuery.isFetchingNextPage}
          onClick={() => {
            void logsQuery.refetch();
          }}
        >
          <RefreshCw className="h-3.5 w-3.5" aria-hidden="true" />
          Refresh
        </Button>
      </div>

      {logsQuery.isLoading && (
        <div className="flex items-center justify-center rounded-md border border-border-subtle bg-surface py-12">
          <LoadingSpinner label="Loading execution logs..." />
        </div>
      )}

      {logsQuery.isError && (
        <ErrorBanner
          error={logsQuery.error}
          onRetry={() => {
            void logsQuery.refetch();
          }}
        />
      )}

      {!logsQuery.isLoading && !logsQuery.isError && (
        <Card
          title="Redacted Log Stream"
          description={`${entries.length} log line${entries.length === 1 ? '' : 's'} loaded`}
        >
          {entries.length === 0 ? (
            <EmptyState
              title="No logs recorded"
              description="No log entries have been persisted for this execution yet."
            />
          ) : (
            <div className="space-y-3">
              <div className="overflow-hidden rounded border border-border-subtle bg-canvas">
                {entries.map((entry) => (
                  <LogRow key={entry.id} entry={entry} />
                ))}
              </div>

              <div className="flex items-center justify-between border-t border-border-subtle pt-3">
                {logsQuery.hasNextPage ? (
                  <Button
                    variant="secondary"
                    size="sm"
                    disabled={logsQuery.isFetchingNextPage}
                    onClick={() => {
                      void logsQuery.fetchNextPage();
                    }}
                  >
                    {logsQuery.isFetchingNextPage ? (
                      <LoadingSpinner size="sm" label="Loading more logs..." />
                    ) : (
                      'Load More'
                    )}
                  </Button>
                ) : (
                  <p className="font-mono text-[11px] text-text-muted">
                    End of available logs
                  </p>
                )}
              </div>
            </div>
          )}
        </Card>
      )}
    </div>
  );
}

