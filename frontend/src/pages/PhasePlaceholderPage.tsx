import { Card } from '../components/ui';

export interface PhasePlaceholderPageProps {
  title: string;
  endpoint: string;
  description: string;
}

export function PhasePlaceholderPage({
  title,
  endpoint,
  description,
}: PhasePlaceholderPageProps) {
  return (
    <div className="space-y-4">
      <div>
        <h1 className="text-lg font-semibold tracking-tight text-text-primary">{title}</h1>
        <p className="mt-0.5 text-xs text-text-secondary">{description}</p>
      </div>
      <Card
        title="Phase 7 Integration Target"
        description="Route guard and shell foundation active"
      >
        <p className="text-xs text-text-secondary">
          Full data tables, filters, and operational actions for{' '}
          <code className="font-mono text-text-primary">{endpoint}</code> will be implemented in
          Phase 7.
        </p>
      </Card>
    </div>
  );
}

