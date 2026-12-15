export interface LoadingSpinnerProps {
  label?: string;
  size?: 'sm' | 'md';
}

export function LoadingSpinner({ label = 'Loading...', size = 'md' }: LoadingSpinnerProps) {
  const dim = size === 'sm' ? 'h-4 w-4' : 'h-6 w-6';
  return (
    <div role="status" className="inline-flex items-center gap-2 text-xs text-text-secondary">
      <span
        aria-hidden="true"
        className={`${dim} animate-spin rounded-full border-2 border-border-subtle border-t-accent-primary`}
      />
      <span>{label}</span>
    </div>
  );
}

