import { useState } from 'react';
import { ArrowRight, RotateCcw, ServerCrash } from 'lucide-react';
import { Button, StatusBadge } from '../ui';

interface WorkerNodeState {
  id: 'worker-01' | 'worker-02' | 'worker-03';
  status: 'ACTIVE' | 'OFFLINE';
  roleLabel: string;
}

export function TopologyPreview() {
  const [crashSimulated, setCrashSimulated] = useState(false);

  const workers: WorkerNodeState[] = [
    {
      id: 'worker-01',
      status: 'ACTIVE',
      roleLabel: 'Lease epoch 14 · Ready',
    },
    {
      id: 'worker-02',
      status: crashSimulated ? 'OFFLINE' : 'ACTIVE',
      roleLabel: crashSimulated
        ? 'Heartbeat expired · Reclaimed'
        : 'Claiming Order Event · Epoch 15',
    },
    {
      id: 'worker-03',
      status: 'ACTIVE',
      roleLabel: crashSimulated
        ? 'Failover claimed · Epoch 16'
        : 'Standby · 50 slots',
    },
  ];

  const activeTraceText = crashSimulated
    ? 'lease_reaper -> RETRY_SCHEDULED -> worker-03 claimed (epoch 16)'
    : 'PostgreSQL claim (epoch 15) -> worker-02 executing -> COMPLETED';

  return (
    <div className="surface-highlight flex flex-col justify-between rounded-lg border border-border-subtle bg-surface p-6">
      <div>
        <div className="flex flex-wrap items-center justify-between gap-3 border-b border-border-subtle pb-3">
          <div>
            <p className="font-mono text-[11px] uppercase tracking-wider text-accent-primary">
              Interactive Architecture Preview
            </p>
            <h2 className="mt-0.5 text-sm font-semibold text-text-primary">
              Order Event → Priority Queue → Worker Node Pool → Execution Trace
            </h2>
          </div>
          <span className="rounded border border-border-subtle bg-canvas px-2 py-0.5 font-mono text-[10px] text-text-secondary">
            SIMULATED PREVIEW
          </span>
        </div>

        <p className="mt-3 text-xs text-text-secondary">
          Illustrative local simulation demonstrating PostgreSQL monotonic{' '}
          <code className="font-mono text-text-primary">lease_epoch</code> fencing and
          failover. No live backend jobs or workers are mutated.
        </p>

        {/* Pipeline stages */}
        <div className="mt-5 grid grid-cols-1 gap-3 sm:grid-cols-4">
          <div className="rounded border border-border-subtle bg-canvas p-3">
            <p className="font-mono text-[10px] uppercase text-text-muted">1. Ingress</p>
            <p className="mt-1 text-xs font-medium text-text-primary">Order Event</p>
            <p className="mt-1 font-mono text-[11px] text-text-secondary">
              Idempotent Tx + Outbox
            </p>
          </div>

          <div className="rounded border border-border-subtle bg-canvas p-3">
            <p className="font-mono text-[10px] uppercase text-text-muted">2. Dispatch</p>
            <p className="mt-1 text-xs font-medium text-text-primary">Priority Queue</p>
            <p className="mt-1 font-mono text-[11px] text-text-secondary">
              Redis HIGH · PG authoritative
            </p>
          </div>

          <div className="rounded border border-border-subtle bg-canvas p-3 sm:col-span-2">
            <p className="font-mono text-[10px] uppercase text-text-muted">
              3. Worker Node Pool
            </p>
            <div className="mt-2 space-y-2">
              {workers.map((worker) => {
                const isFailoverTarget = crashSimulated && worker.id === 'worker-03';
                return (
                  <div
                    key={worker.id}
                    data-testid={`topology-${worker.id}`}
                    className={`flex items-center justify-between gap-2 rounded border px-2.5 py-1.5 text-xs ${
                      worker.status === 'OFFLINE'
                        ? 'border-red-200 bg-red-50'
                        : isFailoverTarget
                          ? 'border-sky-300 bg-sky-50'
                          : 'border-border-subtle bg-surface'
                    }`}
                  >
                    <div className="min-w-0">
                      <p className="font-mono font-medium text-text-primary">
                        {worker.id}
                        {isFailoverTarget && (
                          <span className="ml-2 text-[10px] text-accent-primary">
                            FAILOVER TARGET
                          </span>
                        )}
                      </p>
                      <p className="truncate font-mono text-[10px] text-text-secondary">
                        {worker.roleLabel}
                      </p>
                    </div>
                    <StatusBadge status={worker.status} />
                  </div>
                );
              })}
            </div>
          </div>
        </div>

        {/* Execution trace bar */}
        <div className="mt-4 rounded border border-border-subtle bg-canvas px-3 py-2.5">
          <div className="flex items-center gap-2 text-[11px] text-text-secondary">
            <ArrowRight className="h-3.5 w-3.5 text-accent-primary shrink-0" aria-hidden="true" />
            <span className="font-mono text-text-primary">4. Execution Trace:</span>
            <span className="font-mono tabular-nums" data-testid="topology-trace">
              {activeTraceText}
            </span>
          </div>
        </div>
      </div>

      {/* Controls */}
      <div className="mt-5 flex flex-wrap items-center justify-between gap-3 border-t border-border-subtle pt-4">
        <div className="flex flex-wrap items-center gap-2">
          <Button
            variant={crashSimulated ? 'danger' : 'secondary'}
            size="sm"
            aria-pressed={crashSimulated}
            onClick={() => setCrashSimulated((prev) => !prev)}
          >
            <ServerCrash className="h-3.5 w-3.5" aria-hidden="true" />
            Simulate Worker Crash
          </Button>
          <Button
            variant="ghost"
            size="sm"
            disabled={!crashSimulated}
            onClick={() => setCrashSimulated(false)}
          >
            <RotateCcw className="h-3.5 w-3.5" aria-hidden="true" />
            Reset
          </Button>
        </div>
        <span className="font-mono text-[11px] text-text-muted">
          Local simulation · Zero API calls
        </span>
      </div>
    </div>
  );
}

