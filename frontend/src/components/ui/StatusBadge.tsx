export type StatusTone = 'success' | 'running' | 'warning' | 'danger' | 'neutral';

export interface StatusBadgeProps {
  status: string;
  label?: string;
  className?: string;
}

const STATUS_TONE_MAP: Record<string, StatusTone> = {
  COMPLETED: 'success',
  SUCCEEDED: 'success',
  PUBLISHED: 'success',
  READY: 'success',
  ACTIVE: 'success',
  UP: 'success',
  RUNNING: 'running',
  PROCESSING: 'running',
  STAGED: 'warning',
  QUEUED: 'warning',
  PENDING: 'warning',
  RETRY_SCHEDULED: 'warning',
  DRAINING: 'warning',
  CHECKING: 'warning',
  DEAD_LETTER: 'danger',
  FAILED: 'danger',
  TIMED_OUT: 'danger',
  OFFLINE: 'danger',
  DOWN: 'danger',
  CANCELLED: 'neutral',
  UNKNOWN: 'neutral',
};

const TONE_CLASSES: Record<StatusTone, { badge: string; dot: string }> = {
  success: {
    badge: 'border-emerald-200 bg-emerald-50 text-emerald-700',
    dot: 'bg-emerald-600',
  },
  running: {
    badge: 'border-blue-200 bg-blue-50 text-blue-700',
    dot: 'bg-blue-600',
  },
  warning: {
    badge: 'border-amber-200 bg-amber-50 text-amber-800',
    dot: 'bg-amber-600',
  },
  danger: {
    badge: 'border-red-200 bg-red-50 text-red-700',
    dot: 'bg-red-600',
  },
  neutral: {
    badge: 'border-border-subtle bg-hover text-text-secondary',
    dot: 'bg-status-neutral',
  },
};

const PULSING_STATUSES = new Set(['RUNNING', 'ACTIVE', 'PROCESSING']);

export function StatusBadge({ status, label, className = '' }: StatusBadgeProps) {
  const normalized = status.toUpperCase();
  const tone = STATUS_TONE_MAP[normalized] ?? 'neutral';
  const styles = TONE_CLASSES[tone];
  const shouldPulse = PULSING_STATUSES.has(normalized);
  const displayLabel = label ?? status;

  return (
    <span
      className={`inline-flex items-center gap-1.5 rounded border px-2 py-0.5 font-mono text-[11px] font-medium tracking-wide ${styles.badge} ${className}`}
      data-status={normalized}
    >
      <span
        aria-hidden="true"
        className={`h-1.5 w-1.5 rounded-full ${styles.dot} ${shouldPulse ? 'animate-status-pulse' : ''}`}
      />
      <span>{displayLabel}</span>
    </span>
  );
}

