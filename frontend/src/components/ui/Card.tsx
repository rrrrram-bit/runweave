import React from 'react';

export interface CardProps extends React.HTMLAttributes<HTMLDivElement> {
  title?: string;
  description?: string;
  headerAction?: React.ReactNode;
}

export function Card({
  title,
  description,
  headerAction,
  className = '',
  children,
  ...rest
}: CardProps) {
  return (
    <section
      className={`surface-highlight rounded-lg border border-border-subtle bg-surface ${className}`}
      {...rest}
    >
      {(title || description || headerAction) && (
        <div className="flex items-start justify-between gap-4 border-b border-border-subtle px-5 py-3.5">
          <div>
            {title && (
              <h2 className="text-sm font-semibold text-text-primary">{title}</h2>
            )}
            {description && (
              <p className="mt-0.5 text-xs text-text-secondary">{description}</p>
            )}
          </div>
          {headerAction && <div className="shrink-0">{headerAction}</div>}
        </div>
      )}
      <div className="p-5">{children}</div>
    </section>
  );
}

