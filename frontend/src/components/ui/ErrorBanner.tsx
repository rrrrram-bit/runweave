import { AlertTriangle, RefreshCw } from 'lucide-react';
import { ApiProblemError } from '../../api/client';
import { Button } from './Button';

export interface ErrorBannerProps {
  error: unknown;
  title?: string;
  onRetry?: () => void;
}

function extractErrorDetails(error: unknown): {
  title: string;
  detail: string;
  retryAfterSeconds?: number;
} {
  if (error instanceof ApiProblemError) {
    return {
      title: error.title,
      detail: error.detail,
      retryAfterSeconds: error.retryAfterSeconds,
    };
  }
  if (error instanceof Error) {
    return {
      title: 'Request Failed',
      detail: error.message,
    };
  }
  return {
    title: 'Unexpected Error',
    detail: 'An unexpected error occurred while communicating with RunWeave.',
  };
}

export function ErrorBanner({ error, title, onRetry }: ErrorBannerProps) {
  const parsed = extractErrorDetails(error);

  return (
    <div
      role="alert"
      className="flex flex-wrap items-start justify-between gap-3 rounded-md border border-status-danger/40 bg-status-danger/10 px-4 py-3 text-xs"
    >
      <div className="flex items-start gap-2.5">
        <AlertTriangle className="mt-0.5 h-4 w-4 shrink-0 text-status-danger" aria-hidden="true" />
        <div>
          <p className="font-medium text-text-primary">{title ?? parsed.title}</p>
          <p className="mt-0.5 text-text-secondary">{parsed.detail}</p>
          {parsed.retryAfterSeconds !== undefined && (
            <p className="mt-1 font-mono text-[11px] text-status-warning tabular-nums">
              Retry after {parsed.retryAfterSeconds}s
            </p>
          )}
        </div>
      </div>
      {onRetry && (
        <Button variant="secondary" size="sm" onClick={onRetry}>
          <RefreshCw className="h-3.5 w-3.5" aria-hidden="true" />
          Retry
        </Button>
      )}
    </div>
  );
}

